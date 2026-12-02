package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"hermes/testdata/synthetic"
)

func TestRereviewRejectedFinalCannotBorrowAnotherAttemptsResourceBackoff(t *testing.T) {
	f, owner, original := drGraph(t)
	f.c.cfg.MaxAttempts = 3
	f.cfg.MaxAttempts = 3
	ctx := context.Background()
	drCollect(t, f, owner, &kaggle.CPUHTTPError{Status: 429})
	replacement, err := drNext(t, f, "rereview-domain-D")
	if err != nil {
		t.Fatal(err)
	}
	denv, err := f.c.FiniteBundle(ctx, replacement.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	d := denv.Bundle.Members[0].Work.Assignment
	finalD := finiteNoStart(denv, denv.Bundle.Members[0])
	allocation, _ := contracts.Digest(d.Allocation)
	finalD.ResourceStop = &contracts.ResourceStop{Receipt: finiteReceipt(*d, "rereview-D-memory"), Kind: "memory_limit", Source: "synthetic_test_event", Phase: "prepare", AllocationDigest: allocation, KnownInadequateLimit: d.Allocation.Resources.MemoryBytes, EvidenceReference: "original D preparation pressure"}
	if _, err = f.c.ImportFiniteFinal(ctx, finalD); err != nil {
		t.Fatal(err)
	}

	member := original.Bundle.Members[0]
	a := member.Work.Assignment
	candidate, body := singleCandidate(*a, member.Work.Units[0])
	var value synthetic.Result
	if err = json.Unmarshal(body, &value); err != nil {
		t.Fatal(err)
	}
	value.Value = "wrong"
	body = encoded(value)
	candidate.Files[0].Artifact.Digest = contracts.Hash(body)
	candidate.Files[0].Artifact.Size = int64(len(body))
	artifact := candidate.Files[0].Artifact
	if err = f.c.PublishFiniteArtifact(ctx, original.BundleDigest, member.AssignmentDigest, a.AssignmentID, artifact.Digest, artifact.Size, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	raw, err := f.c.ImportFiniteCandidate(ctx, original.BundleDigest, contracts.CandidateReport{Receipt: finiteReceipt(*a, "rereview-late-A-result"), Candidate: candidate})
	if err != nil {
		t.Fatal(err)
	}
	control := t.TempDir()
	if err = os.WriteFile(filepath.Join(control, "mode"), []byte("validate"), 0600); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	f.c.cfg.ValidatorArgv = []string{executable, "-test.run=^TestPerryValidatorProcess$", "--", control}
	if err = f.c.validateNext(ctx); err != nil {
		t.Fatal(err)
	}
	var state string
	digest, _ := contracts.Digest(candidate)
	if err = f.c.db.QueryRow("SELECT state FROM candidates WHERE digest=?", digest).Scan(&state); err != nil || state != "rejected" {
		t.Fatal("real validator did not reject A", state, err)
	}
	if len(raw.Members) != 1 {
		t.Fatal("unexpected raw ACK", raw)
	}

	// A truthfully completed publication, not necessarily successful validation.
	// Its final is legal and removes the last remaining execution owner.
	finalA := finiteNoStart(original, member)
	finalA.Reconciliation.ProcessStarted = true
	finalA.Reconciliation.Started = []string{candidate.UnitID}
	finalA.Reconciliation.CandidateDigests = []string{digest}
	finalA.Final.NeverStarted = nil
	finalA.Final.Completed = []string{candidate.UnitID}
	if _, err = f.c.ImportFiniteFinal(ctx, finalA); err != nil {
		t.Fatal(err)
	}
	status, err := f.c.UnitStatus(ctx, a.RunID, candidate.UnitID)
	if err != nil || len(status.Owners) != 0 || status.AttemptsUsed != 2 || status.AcceptedCandidate != "" {
		t.Fatal("not the last-owner ordering", status, err)
	}
	if !strings.Contains(strings.Join(status.Blockers, ";"), "domain rejection:") {
		t.Fatal("inspection hid A domain rejection behind D resource history", status)
	}

	var after string
	if err = f.c.db.QueryRow("SELECT next_after FROM resource_failures WHERE assignment_id=?", d.AssignmentID).Scan(&after); err != nil {
		t.Fatal(err)
	}
	bound, err := time.Parse(time.RFC3339Nano, after)
	if err != nil {
		t.Fatal(err)
	}
	if wait := time.Until(bound); wait > 0 {
		if wait > time.Second {
			t.Fatal("fixture backoff exceeded expected bound")
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		<-timer.C
	}
	if next, err := drNext(t, f, "rereview-domain-E"); !errors.Is(err, ErrFiniteUnavailable) {
		t.Fatal("rejected A final let E borrow D resource authority", next, err)
	}
	afterStatus, err := f.c.UnitStatus(ctx, a.RunID, candidate.UnitID)
	if err != nil || afterStatus.AttemptsUsed != 2 || len(afterStatus.Owners) != 0 || afterStatus.AcceptedCandidate != "" {
		t.Fatal("failed eligibility mutated history", afterStatus, err)
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	f.c = ingressOpen(t, f.cfg)
	if err = f.c.ConfigureKaggleCPUPlanning(ctx, f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.runtime}); err != nil {
		t.Fatal(err)
	}
	if next, err := drNext(t, f, "rereview-domain-E-after-reopen"); !errors.Is(err, ErrFiniteUnavailable) {
		t.Fatal("reopen bypassed ordinary rejection", next, err)
	}
}
