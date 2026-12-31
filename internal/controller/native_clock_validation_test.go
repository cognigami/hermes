package controller

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"hermes/internal/contracts"
)

func ScenarioNativeControlOnlyOriginalAssignmentSidecar(t *testing.T, constructors HTTPConstructors) {
	f, report := nativeAuthorityWork(t, constructors, false)
	f.stopValidation()
	ctx := context.Background()
	var result contracts.ReconcileResult
	if err := f.worker.Do(ctx, "POST", "/v1/reconcile", report, &result); err != nil || !result.NativeClockOmission {
		t.Fatal("original native authority missing", result, err)
	}
	var assignment contracts.Assignment
	var original []byte
	if err := f.c.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", report.AssignmentID).Scan(&original); err != nil {
		t.Fatal(err)
	}
	if err := contracts.Decode(bytes.NewReader(original), &assignment); err != nil || !assignment.ExecutionClocksOmitted() {
		t.Fatal("original native clock form", err)
	}
	unit := oneSubmission("native-authority").Units[0]
	candidate, data := singleCandidate(assignment, unit)
	ref := candidate.Files[0].Artifact
	if err := f.worker.Publish(ctx, ref.Digest, ref.Size, assignment.AssignmentID, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	receipt := report.Receipt
	receipt.RequestID = "native-sidecar-candidate"
	if err := f.worker.Do(ctx, "POST", "/v1/candidate", contracts.CandidateReport{Receipt: receipt, Candidate: candidate}, nil); err != nil {
		t.Fatal(err)
	}
	var unitBody, candidateBody []byte
	if err := f.c.db.QueryRow("SELECT definition FROM definitions WHERE unit_id=?", unit.UnitID).Scan(&unitBody); err != nil {
		t.Fatal(err)
	}
	if err := f.c.db.QueryRow("SELECT manifest FROM candidates WHERE assignment_id=?", assignment.AssignmentID).Scan(&candidateBody); err != nil {
		t.Fatal(err)
	}
	control := t.TempDir()
	for name, body := range map[string][]byte{"assignment": original, "unit": unitBody, "candidate": candidateBody} {
		if err := os.WriteFile(filepath.Join(control, name), body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	f.c.cfg.ValidatorArgv = []string{executable, "-test.run=^TestValidatorAssignmentSidecarProcess$", "--", control}
	if err := f.c.validateNext(ctx); err != nil {
		t.Fatal(err)
	}
	if ingressCount(t, f.c, "acceptances") != 1 || ingressCount(t, f.c, "controller_storage") != 0 {
		t.Fatal("native trusted sidecar was not accepted/joined with ordinary validator cleanup")
	}
	var after []byte
	if err := f.c.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", assignment.AssignmentID).Scan(&after); err != nil || !bytes.Equal(after, original) {
		t.Fatal("native validation rewrote original omitted assignment", err)
	}
}
