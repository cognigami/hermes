package controller

import (
	"context"
	"encoding/json"
	"runtime"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/platform"
)

func nativeAuthorityWork(t *testing.T, constructors HTTPConstructors, bounded bool) (*fixture, contracts.ReconcileRequest) {
	t.Helper()
	f := setup(t, constructors)
	if bounded {
		f.c.cfg.StopAfter, f.c.cfg.TerminateAfter, f.c.cfg.HandoffAfter = time.Minute, 2*time.Minute, 3*time.Minute
	}
	observed, err := platform.ObserveResources(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	registration := contracts.WorkerRegistration{SchemaVersion: 1, RequestID: "native-register", WorkerID: "local", SessionID: "native-session", HostID: "local", GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, TotalSpoolBytes: new(int64), Observed: observed}
	var budget contracts.HostBudget
	if err := f.worker.Do(context.Background(), "POST", "/v1/register", registration, &budget); err != nil {
		t.Fatal(err)
	}
	if err := f.operator.Do(context.Background(), "POST", "/v1/runs", oneSubmission("native-authority"), nil); err != nil {
		t.Fatal(err)
	}
	var work contracts.Work
	if err := f.worker.Do(context.Background(), "POST", "/v1/poll", contracts.PollRequest{SchemaVersion: 1, RequestID: "native-authority-poll", WorkerID: "local", SessionID: "native-session"}, &work); err != nil || work.Assignment == nil {
		t.Fatal("native original issuance", err)
	}
	a := *work.Assignment
	if a.ExecutionClocksOmitted() == bounded {
		t.Fatal("wrong original clock form")
	}
	digest, _ := contracts.Digest(a)
	return f, contracts.ReconcileRequest{Receipt: contracts.Receipt{SchemaVersion: 1, RequestID: "native-auth-reconcile", AssignmentID: a.AssignmentID, WorkerID: a.WorkerID, SessionID: a.SessionID}, Revision: 1, AssignmentDigest: digest}
}

func ScenarioNativeClockAuthorityOriginalNativeAndEveryReconcileState(t *testing.T, constructors HTTPConstructors) {
	f, report := nativeAuthorityWork(t, constructors, false)
	ctx := context.Background()
	var result contracts.ReconcileResult
	if err := f.worker.Do(ctx, "POST", "/v1/reconcile", report, &result); err != nil || !result.NativeClockOmission || result.State != "owned" {
		t.Fatal("native omission not attested", result, err)
	}
	if err := f.worker.Do(ctx, "POST", "/v1/reconcile", report, &result); err != nil || !result.NativeClockOmission {
		t.Fatal("cached original attestation lost", result, err)
	}
	var original contracts.Assignment
	var body []byte
	if err := f.c.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", report.AssignmentID).Scan(&body); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(body, &original); err != nil {
		t.Fatal(err)
	}
	report.Revision = 3
	report.RequestID = "native-auth-uncertain"
	report.ProcessStarted = true
	report.Started = []string{original.Units[0].UnitID}
	if err := f.worker.Do(ctx, "POST", "/v1/reconcile", report, &result); err != nil || !result.NativeClockOmission || result.State != "uncertain" {
		t.Fatal("attestation cleared uncertainty", result, err)
	}
	stale := report
	stale.Revision = 2
	stale.RequestID = "native-auth-stale"
	if err := f.worker.Do(ctx, "POST", "/v1/reconcile", stale, &result); err != nil || !result.NativeClockOmission || result.State != "uncertain" {
		t.Fatal("stale branch lost original authority", result, err)
	}
	report.Revision = 4
	report.RequestID = "native-auth-confirmed"
	report.Quiescent = true
	report.Termination = nativeControllerProof(report)
	if err := f.worker.Do(ctx, "POST", "/v1/reconcile", report, &result); err != nil || !result.NativeClockOmission || result.State != "quiescent_pending_delivery" {
		t.Fatal("confirmed native omission recovery", result, err)
	}
	final := contracts.FinalReport{Receipt: report.Receipt, Interrupted: append([]string(nil), report.Started...)}
	final.RequestID = "native-auth-final"
	if err := f.worker.Do(ctx, "POST", "/v1/final", final, nil); err != nil {
		t.Fatal(err)
	}
	report.Revision++
	report.RequestID = "native-auth-terminal"
	if err := f.worker.Do(ctx, "POST", "/v1/reconcile", report, &result); err != nil || !result.NativeClockOmission || result.State != "terminal" {
		t.Fatal("terminal branch lost native authority", result, err)
	}
}

func ScenarioNativeClockAuthorityBoundedAndUnregisteredCannotBorrowOmission(t *testing.T, constructors HTTPConstructors) {
	f, report := nativeAuthorityWork(t, constructors, true)
	var result contracts.ReconcileResult
	if err := f.worker.Do(context.Background(), "POST", "/v1/reconcile", report, &result); err != nil || result.NativeClockOmission {
		t.Fatal("bounded original acquired omission authority", result, err)
	}
	f, report = nativeAuthorityWork(t, constructors, false)
	// A different session's registration is not original-session provenance.
	if _, err := f.c.db.Exec("DELETE FROM host_observations WHERE host_id='local'"); err != nil {
		t.Fatal(err)
	}
	if err := f.worker.Do(context.Background(), "POST", "/v1/reconcile", report, &result); err != nil || result.NativeClockOmission {
		t.Fatal("missing native registration authorized omission", result, err)
	}
}

func TestNativeClockAuthorityNeverComesFromOmittedKaggleMember(t *testing.T) {
	f := clockOmittedCPU(t)
	a := *f.env.Bundle.Members[0].Work.Assignment
	if !a.ExecutionClocksOmitted() {
		t.Fatal("fixture not omitted")
	}
	digest, _ := contracts.Digest(a)
	report := contracts.ReconcileRequest{Receipt: contracts.Receipt{SchemaVersion: 1, RequestID: "finite-is-not-native", AssignmentID: a.AssignmentID, WorkerID: a.WorkerID, SessionID: a.SessionID}, Revision: 1, AssignmentDigest: digest}
	tx, err := f.f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	value, err := f.f.c.reconcile(tx, report)
	if err != nil {
		t.Fatal(err)
	}
	if value.(contracts.ReconcileResult).NativeClockOmission {
		t.Fatal("finite omission became native authority")
	}
}
