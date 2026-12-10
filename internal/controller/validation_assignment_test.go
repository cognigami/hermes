package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"hermes/internal/contracts"
)

// A real child consumes the fixed sidecar without adding a validator flag or
// changing either established candidate.json/unit.json representation.
func TestValidatorAssignmentSidecarProcess(t *testing.T) {
	marker := -1
	for i, arg := range os.Args {
		if arg == "--" {
			marker = i
			break
		}
	}
	if marker < 0 || marker+1 >= len(os.Args) {
		return
	}
	control := os.Args[marker+1]
	flags := flag.NewFlagSet("validator-assignment", flag.ContinueOnError)
	manifest := flags.String("manifest", "", "")
	root := flags.String("root", "", "")
	unit := flags.String("unit", "", "")
	if flags.Parse(os.Args[marker+2:]) != nil || len(flags.Args()) != 0 {
		os.Exit(2)
	}
	dir := filepath.Dir(*unit)
	if *manifest != filepath.Join(dir, "candidate.json") || *root != filepath.Join(dir, "result") {
		os.Exit(2)
	}
	for _, file := range []struct{ actual, expected string }{{*manifest, "candidate"}, {*unit, "unit"}, {filepath.Join(dir, "assignment.json"), "assignment"}} {
		actual, err := os.ReadFile(file.actual)
		expected, expectedErr := os.ReadFile(filepath.Join(control, file.expected))
		if err != nil || expectedErr != nil || !bytes.Equal(actual, expected) {
			os.Exit(2)
		}
	}
	info, err := os.Stat(filepath.Join(dir, "assignment.json"))
	if err != nil || info.Mode().Perm() != 0600 {
		os.Exit(2)
	}
	if _, err := os.Stat(filepath.Join(*root, "assignment.json")); !os.IsNotExist(err) {
		os.Exit(2)
	}
	if json.NewEncoder(os.Stdout).Encode(contracts.Verdict{SchemaVersion: 1, Valid: true, Reason: "exact trusted assignment sidecar"}) != nil {
		os.Exit(2)
	}
	os.Exit(0)
}

func pendingAssignmentValidation(t *testing.T, omitted bool) (*fcFixture, contracts.Candidate) {
	t.Helper()
	var f *fcFixture
	var envelope contracts.FiniteBundleEnvelope
	if omitted {
		fixture := clockOmittedCPU(t)
		f, envelope = fixture.f, fixture.env
	} else {
		f = fcNew(t)
		fcSubmit(t, f.c, "assignment-sidecar", nil)
		_, envelope = fcPlan(t, f)
	}
	member := envelope.Bundle.Members[0]
	candidate, data := singleCandidate(*member.Work.Assignment, member.Work.Units[0])
	ref := candidate.Files[0].Artifact
	if err := f.c.PublishFiniteArtifact(context.Background(), envelope.BundleDigest, member.AssignmentDigest, candidate.AssignmentID, ref.Digest, ref.Size, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.c.ImportFiniteCandidate(context.Background(), envelope.BundleDigest, contracts.CandidateReport{Receipt: finiteReceipt(*member.Work.Assignment, "sidecar-candidate"), Candidate: candidate}); err != nil {
		t.Fatal(err)
	}
	return f, candidate
}

func TestValidatorOriginalAssignmentSidecarAndLegacyCompatibility(t *testing.T) {
	for _, omitted := range []bool{false, true} {
		for _, legacy := range []bool{false, true} {
			name := map[bool]string{false: "bounded", true: "omitted"}[omitted] + map[bool]string{false: "/sidecar", true: "/legacy_validator"}[legacy]
			t.Run(name, func(t *testing.T) {
				f, candidate := pendingAssignmentValidation(t, omitted)
				control := t.TempDir()
				var assignment, unit, manifest []byte
				if err := f.c.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", candidate.AssignmentID).Scan(&assignment); err != nil {
					t.Fatal(err)
				}
				if err := f.c.db.QueryRow("SELECT definition FROM definitions WHERE unit_id=?", candidate.UnitID).Scan(&unit); err != nil {
					t.Fatal(err)
				}
				if err := f.c.db.QueryRow("SELECT manifest FROM candidates WHERE assignment_id=?", candidate.AssignmentID).Scan(&manifest); err != nil {
					t.Fatal(err)
				}
				for name, body := range map[string][]byte{"assignment": assignment, "unit": unit, "candidate": manifest, "mode": []byte("accept")} {
					if err := os.WriteFile(filepath.Join(control, name), body, 0600); err != nil {
						t.Fatal(err)
					}
				}
				executable, err := os.Executable()
				if err != nil {
					t.Fatal(err)
				}
				process := "^TestValidatorAssignmentSidecarProcess$"
				if legacy {
					process = "^TestPerryValidatorProcess$"
				}
				f.c.cfg.ValidatorArgv = []string{executable, "-test.run=" + process, "--", control}
				if err = f.c.validateNext(context.Background()); err != nil {
					t.Fatal(err)
				}
				if ingressCount(t, f.c, "acceptances") != 1 || ingressCount(t, f.c, "controller_storage") != 0 {
					t.Fatal("sidecar/legacy child did not accept and join ordinary cleanup")
				}
				var retained []byte
				if err = f.c.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", candidate.AssignmentID).Scan(&retained); err != nil || !bytes.Equal(retained, assignment) {
					t.Fatal("validation rewrote original authority", err)
				}
			})
		}
	}
}

func TestValidatorAssignmentBindingMismatchFailsBeforeChildReservation(t *testing.T) {
	for _, mismatch := range []string{"assignment", "attempt", "unit", "spec", "run", "runtime", "original_id", "original_member"} {
		t.Run(mismatch, func(t *testing.T) {
			f, candidate := pendingAssignmentValidation(t, true)
			originalID := candidate.AssignmentID
			if mismatch == "original_id" || mismatch == "original_member" || mismatch == "run" || mismatch == "runtime" {
				var manifest []byte
				if err := f.c.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", originalID).Scan(&manifest); err != nil {
					t.Fatal(err)
				}
				var assignment contracts.Assignment
				if err := contracts.Decode(bytes.NewReader(manifest), &assignment); err != nil {
					t.Fatal(err)
				}
				switch mismatch {
				case "original_id":
					assignment.AssignmentID = "different-original"
				case "run":
					assignment.RunID = "different-run"
				case "runtime":
					assignment.Runtime = "different-runtime"
				default:
					assignment.Units[0].SpecDigest = contracts.Hash([]byte("different-original-spec"))
				}
				if _, err := f.c.db.Exec("UPDATE assignments SET manifest=? WHERE id=?", encoded(assignment), originalID); err != nil {
					t.Fatal(err)
				}
			} else {
				switch mismatch {
				case "assignment":
					candidate.AssignmentID = "different-assignment"
				case "attempt":
					candidate.AttemptID = "different-attempt"
				case "unit":
					candidate.UnitID = "different-unit"
				case "spec":
					candidate.SpecDigest = contracts.Hash([]byte("different-spec"))
				}
				if _, err := f.c.db.Exec("UPDATE candidates SET manifest=? WHERE assignment_id=?", encoded(candidate), originalID); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.c.validateNext(context.Background()); err == nil {
				t.Fatal("mismatched original assignment reached validation")
			}
			if ingressCount(t, f.c, "validator_claims") != 0 || ingressCount(t, f.c, "controller_storage") != 0 || ingressCount(t, f.c, "acceptances") != 0 {
				t.Fatal("binding failure reserved a child or fabricated acceptance")
			}
			var state string
			var attempts int
			if err := f.c.db.QueryRow("SELECT state,attempts FROM candidates WHERE assignment_id=?", originalID).Scan(&state, &attempts); err != nil || state != "pending" || attempts != 0 {
				t.Fatal("binding failure became a domain verdict or charged attempt", state, attempts, err)
			}
		})
	}
}
