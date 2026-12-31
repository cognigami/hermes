package controller

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func nativeRecoveryWork(t *testing.T, constructors HTTPConstructors) (*fixture, contracts.Work, contracts.ReconcileRequest, contracts.Candidate, []byte) {
	t.Helper()
	f := setup(t, constructors)
	f.stopValidation()
	// This regression protects historical explicitly bounded receipts, not the
	// future connected-native omission default.
	f.c.cfg.StopAfter, f.c.cfg.TerminateAfter, f.c.cfg.HandoffAfter = 5*time.Minute, 6*time.Minute, 7*time.Minute
	ctx := context.Background()
	s := oneSubmission("native-retained")
	for _, id := range []string{"second", "third"} {
		u := s.Units[0]
		u.UnitID = id
		u.SpecDigest = contracts.Hash([]byte(id))
		s.Units = append(s.Units, u)
		s.Packages[0].Units = append(s.Packages[0].Units, contracts.UnitRef{UnitID: id, SpecDigest: u.SpecDigest})
	}
	if err := f.operator.Do(ctx, "POST", "/v1/runs", s, nil); err != nil {
		t.Fatal(err)
	}
	var w contracts.Work
	if err := f.worker.Do(ctx, "POST", "/v1/poll", contracts.PollRequest{SchemaVersion: 1, RequestID: "native-original-poll", WorkerID: "local", SessionID: "session"}, &w); err != nil || w.Assignment == nil {
		t.Fatal("original poll", err)
	}
	a := *w.Assignment
	digest, _ := contracts.Digest(a)
	candidate, data := singleCandidate(a, s.Units[0])
	candidateDigest, _ := contracts.Digest(candidate)
	r := contracts.ReconcileRequest{Receipt: contracts.Receipt{SchemaVersion: 1, RequestID: "native-original-uncertain", AssignmentID: a.AssignmentID, WorkerID: a.WorkerID, SessionID: a.SessionID}, Revision: 1, AssignmentDigest: digest, ProcessStarted: true, Started: []string{a.Units[0].UnitID, a.Units[1].UnitID}, CandidateDigests: []string{candidateDigest}}
	var result contracts.ReconcileResult
	if err := f.worker.Do(ctx, "POST", "/v1/reconcile", r, &result); err != nil || result.State != "uncertain" {
		t.Fatal("original uncertainty", result, err)
	}
	return f, w, r, candidate, data
}

func nativeControllerProof(r contracts.ReconcileRequest) *contracts.NativeTerminationConfirmation {
	return &contracts.NativeTerminationConfirmation{SchemaVersion: 1, RequestID: "original-termination-confirmation", WorkerID: r.WorkerID, SessionID: r.SessionID, AssignmentID: r.AssignmentID, AssignmentDigest: r.AssignmentDigest, ExpectedJournalDigest: contracts.Hash([]byte("synthetic original retained journal")), ExecutionTerminated: true, EvidenceKind: "operator_exact_execution_terminated", Reason: "Synthetic positive exact termination with original spool retained"}
}

func ScenarioNativeRetainedTerminationUsesOrdinaryFinalWithoutLoss(t *testing.T, constructors HTTPConstructors) {
	f, w, report, candidate, data := nativeRecoveryWork(t, constructors)
	ctx := context.Background()
	a := *w.Assignment
	var result contracts.ReconcileResult
	// Ordinary proofless quiescence cannot clear the original sticky uncertainty.
	report.Quiescent = true
	report.Revision++
	report.RequestID = "proofless-quiescence"
	if err := f.worker.Do(ctx, "POST", "/v1/reconcile", report, &result); err != nil || result.State != "uncertain" {
		t.Fatal("proofless uncertainty changed", result, err)
	}
	final := contracts.FinalReport{Receipt: report.Receipt, Completed: []string{a.Units[0].UnitID}, Interrupted: []string{a.Units[1].UnitID}, NeverStarted: []string{a.Units[2].UnitID}}
	final.RequestID = "premature-final"
	if err := f.worker.Do(ctx, "POST", "/v1/final", final, nil); err == nil {
		t.Fatal("uncertain final accepted")
	}
	report.Termination = nativeControllerProof(report)
	report.Revision++
	report.RequestID = "native-confirmed-quiescence"
	if err := f.worker.Do(ctx, "POST", "/v1/reconcile", report, &result); err != nil || result.State != "quiescent_pending_delivery" {
		t.Fatal("positive retained-spool confirmation", result, err)
	}
	var owners, terminal, refunded int
	for _, q := range []struct {
		query string
		dst   *int
	}{
		{"SELECT count(*) FROM owners WHERE assignment_id=?", &owners},
		{"SELECT count(*) FROM terminal_evidence WHERE assignment_id=?", &terminal},
		{"SELECT count(*) FROM assignment_unit_charges WHERE assignment_id=? AND refunded!=0", &refunded},
	} {
		if err := f.c.db.QueryRow(q.query, a.AssignmentID).Scan(q.dst); err != nil {
			t.Fatal(err)
		}
	}
	if owners != 3 || terminal != 0 || refunded != 0 {
		t.Fatal("confirmation prematurely released or invented loss", owners, terminal, refunded)
	}
	for _, mode := range []string{"drop", "replace"} {
		bad := report
		bad.Revision++
		bad.RequestID = "proof-" + mode
		if mode == "drop" {
			bad.Termination = nil
		} else {
			proof := *report.Termination
			proof.Reason = "different confirmation"
			bad.Termination = &proof
		}
		if err := f.worker.Do(ctx, "POST", "/v1/reconcile", bad, &result); err == nil {
			t.Fatal("retained proof replaced/removed")
		}
	}
	// Retained bytes still use ordinary ingress and independent application validation.
	ref := candidate.Files[0].Artifact
	if err := f.worker.Publish(ctx, ref.Digest, ref.Size, a.AssignmentID, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	receipt := report.Receipt
	receipt.RequestID = "retained-candidate"
	if err := f.worker.Do(ctx, "POST", "/v1/candidate", contracts.CandidateReport{Receipt: receipt, Candidate: candidate}, nil); err != nil {
		t.Fatal(err)
	}
	if err := f.c.validateNext(ctx); err != nil {
		t.Fatal(err)
	}
	final.RequestID = "original-final"
	if err := f.worker.Do(ctx, "POST", "/v1/final", final, nil); err != nil {
		t.Fatal(err)
	}
	if err := f.worker.Do(ctx, "POST", "/v1/final", final, nil); err != nil {
		t.Fatal("final ACK replay", err)
	}
	var loss, accepted int
	if err := f.c.db.QueryRow("SELECT sum(data_loss) FROM unit_attempts WHERE run_id=?", a.RunID).Scan(&loss); err != nil {
		t.Fatal(err)
	}
	if err := f.c.db.QueryRow("SELECT count(*) FROM acceptances WHERE run_id=?", a.RunID).Scan(&accepted); err != nil {
		t.Fatal(err)
	}
	if err := f.c.db.QueryRow("SELECT count(*) FROM assignment_unit_charges WHERE assignment_id=? AND refunded!=0", a.AssignmentID).Scan(&refunded); err != nil {
		t.Fatal(err)
	}
	if loss != 0 || accepted != 1 || refunded != 1 {
		t.Fatal("final fabricated loss, replayed acceptance or refunded execution", loss, accepted, refunded)
	}
}

func ScenarioNativeRetainedTerminationRejectsContradictions(t *testing.T, constructors HTTPConstructors) {
	f, _, report, _, _ := nativeRecoveryWork(t, constructors)
	report.Quiescent = true
	report.Revision++
	report.Termination = nativeControllerProof(report)
	changes := []func(*contracts.ReconcileRequest){
		func(r *contracts.ReconcileRequest) { r.Termination.ExecutionTerminated = false },
		func(r *contracts.ReconcileRequest) { r.Termination.SessionID = "another-session" },
		func(r *contracts.ReconcileRequest) { r.Termination.WorkerID = "another-worker" },
		func(r *contracts.ReconcileRequest) { r.Termination.AssignmentID = "another-assignment" },
		func(r *contracts.ReconcileRequest) {
			r.Termination.AssignmentDigest = contracts.Hash([]byte("another assignment"))
		},
		func(r *contracts.ReconcileRequest) { r.Termination.EvidenceKind = "deadline_expired" },
		func(r *contracts.ReconcileRequest) { r.Quiescent = false },
		func(r *contracts.ReconcileRequest) { r.Started = r.Started[:1] },
		func(r *contracts.ReconcileRequest) { r.Started = append(append([]string{}, r.Started...), "third") },
		func(r *contracts.ReconcileRequest) { r.CandidateDigests = nil },
	}
	for i, change := range changes {
		bad := report
		proof := *report.Termination
		bad.Termination = &proof
		bad.RequestID = fmt.Sprintf("contradictory-confirmation-%d", i)
		change(&bad)
		var result contracts.ReconcileResult
		if err := f.worker.Do(context.Background(), "POST", "/v1/reconcile", bad, &result); err == nil {
			t.Fatalf("contradiction%d accepted", i)
		}
	}
	var state string
	if err := f.c.db.QueryRow("SELECT state FROM execution_reports WHERE assignment_id=?", report.AssignmentID).Scan(&state); err != nil || state != "uncertain" {
		t.Fatal("bad proofs changed original state", state, err)
	}
}

func ScenarioNativeRetainedTerminationRejectsFiniteMembership(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	envelope := f.seal(t)
	a := *envelope.Bundle.Members[0].Work.Assignment
	digest, _ := contracts.Digest(a)
	report := contracts.ReconcileRequest{Receipt: contracts.Receipt{SchemaVersion: 1, RequestID: "finite-native-proof", AssignmentID: a.AssignmentID, WorkerID: a.WorkerID, SessionID: a.SessionID}, Revision: 1, AssignmentDigest: digest, ProcessStarted: true, Quiescent: true, Started: []string{a.Units[0].UnitID}}
	report.Termination = nativeControllerProof(report)
	var result contracts.ReconcileResult
	if err := f.worker.Do(context.Background(), "POST", "/v1/reconcile", report, &result); err == nil {
		t.Fatal("native proof resolved a finite member")
	}
}
