package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"io"
	"net/http"
	"net/url"
	"testing"
	"time"
)

func ScenarioWorkerBudgetReadsOnlyCurrentHeldOwnNativeReservation(t *testing.T, constructors HTTPConstructors) {
	f, report := nativeAuthorityWork(t, constructors, true)
	f.stopValidation()
	query := url.Values{"session": {report.SessionID}, "assignment": {report.AssignmentID}}
	path := "/v1/worker-budget?" + query.Encode()
	policy := *f.cfg.ResourcePolicy
	policy.Revision++
	policy.Hosts = append([]contracts.HostApproval(nil), policy.Hosts...)
	for i := range policy.Hosts {
		policy.Hosts[i].Limits.SpoolBytes += 1 << 20
	}
	if err := f.operator.Do(context.Background(), "POST", "/v1/resource-policy", contracts.PolicyRequest{SchemaVersion: 1, RequestID: "raised-worker-budget", ExpectedRevision: policy.Revision - 1, Policy: policy}, nil); err != nil {
		t.Fatal(err)
	}
	var before, after int64
	if err := f.c.db.QueryRow("SELECT total_changes()").Scan(&before); err != nil {
		t.Fatal(err)
	}
	var budget contracts.HostBudget
	if err := f.worker.Do(context.Background(), "GET", path, nil, &budget); err != nil {
		t.Fatal(err)
	}
	if budget.PolicyRevision != policy.Revision || budget.Approval.WorkerID != report.WorkerID || budget.Approval.HostID != "local" || budget.Approval.Limits.SpoolBytes != 65<<20 {
		t.Fatal("not the current own-host budget", budget)
	}
	if err := f.c.db.QueryRow("SELECT total_changes()").Scan(&after); err != nil || before != after {
		t.Fatal("budget GET mutated authority", before, after, err)
	}
	if err := f.operator.Do(context.Background(), "GET", path, nil, nil); err == nil {
		t.Fatal("operator principal read worker budget")
	}
	if err := f.other.Do(context.Background(), "GET", path, nil, nil); err == nil {
		t.Fatal("foreign worker read original budget")
	}
	for _, extra := range []string{"&host=local", "&worker=local", "&revision=1", "&session=duplicate"} {
		if err := f.worker.Do(context.Background(), "GET", path+extra, nil, nil); err == nil {
			t.Fatal("selector/duplicate accepted", extra)
		}
	}
	if err := f.worker.Do(context.Background(), "POST", path, report.Receipt, nil); err == nil {
		t.Fatal("budget mutation method accepted")
	}
	for _, mode := range []string{"stale-session", "foreign-assignment", "missing-allocation", "different-allocation", "different-flags", "final", "terminal", "missing-registration", "foreign-registration", "finite"} {
		t.Run(mode, func(t *testing.T) {
			f, report := nativeAuthorityWork(t, constructors, true)
			f.stopValidation()
			query := url.Values{"session": {report.SessionID}, "assignment": {report.AssignmentID}}
			switch mode {
			case "stale-session":
				query.Set("session", "stale-session")
			case "foreign-assignment":
				query.Set("assignment", "foreign-assignment")
			case "missing-allocation":
				if _, err := f.c.db.Exec("DELETE FROM allocation_reservations WHERE assignment_id=?", report.AssignmentID); err != nil {
					t.Fatal(err)
				}
			case "different-allocation":
				if _, err := f.c.db.Exec("UPDATE allocation_reservations SET spool=spool+1 WHERE assignment_id=?", report.AssignmentID); err != nil {
					t.Fatal(err)
				}
			case "different-flags":
				if _, err := f.c.db.Exec("UPDATE allocation_reservations SET exclusive=1-exclusive WHERE assignment_id=?", report.AssignmentID); err != nil {
					t.Fatal(err)
				}
			case "final":
				if _, err := f.c.db.Exec("UPDATE assignments SET final='{}' WHERE id=?", report.AssignmentID); err != nil {
					t.Fatal(err)
				}
			case "terminal":
				if _, err := f.c.db.Exec("INSERT INTO terminal_evidence(assignment_id,manifest) VALUES(?,?)", report.AssignmentID, []byte("{}")); err != nil {
					t.Fatal(err)
				}
			case "missing-registration":
				if _, err := f.c.db.Exec("DELETE FROM host_observations WHERE host_id='local'"); err != nil {
					t.Fatal(err)
				}
			case "foreign-registration":
				var body []byte
				var registered contracts.WorkerRegistration
				if err := f.c.db.QueryRow("SELECT manifest FROM host_observations WHERE host_id='local'").Scan(&body); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(body, &registered); err != nil {
					t.Fatal(err)
				}
				registered.SessionID = "replacement-session"
				if _, err := f.c.db.Exec("UPDATE host_observations SET manifest=? WHERE host_id='local'", encoded(registered)); err != nil {
					t.Fatal(err)
				}
			case "finite":
				// Use the existing fixed finite fixture rather than constructing an
				// invalid finite-members row; its original registered-native fence
				// must not be borrowed by this worker-budget route.
				finite := clockOmittedCPU(t)
				a := finite.env.Bundle.Members[0].Work.Assignment
				tx, err := finite.f.c.db.BeginTx(context.Background(), nil)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if _, err := finite.f.c.retainedWorkerBudget(tx, a.WorkerID, a.SessionID, a.AssignmentID); err == nil {
					t.Fatal("finite allocation read native recovery budget")
				}
				return
			}
			if err := f.worker.Do(context.Background(), "GET", "/v1/worker-budget?"+query.Encode(), nil, nil); err == nil {
				t.Fatal("unheld or mismatched original reservation accepted")
			}
		})
	}
}

func ScenarioWorkerBudgetClosedSelectionUsesOrdinaryReconciliationPublicationAndFinal(t *testing.T, constructors HTTPConstructors) {
	f, report := nativeAuthorityWork(t, constructors, true)
	f.stopValidation()
	var body []byte
	if err := f.c.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", report.AssignmentID).Scan(&body); err != nil {
		t.Fatal(err)
	}
	var assignment contracts.Assignment
	if err := json.Unmarshal(body, &assignment); err != nil {
		t.Fatal(err)
	}
	candidate, payload := singleCandidate(assignment, oneSubmission("native-authority").Units[0])
	report.ProcessStarted, report.Quiescent = true, true
	report.Started = []string{candidate.UnitID}
	report.Termination = nativeControllerProof(report)
	report.Termination.ClosedManifestPath = "original-closed.json"
	report.Termination.ClosedCandidateDigest, _ = contracts.Digest(candidate)
	var reconciliation contracts.ReconcileResult
	if err := f.worker.Do(context.Background(), "POST", "/v1/reconcile", report, &reconciliation); err != nil || reconciliation.State != "quiescent_pending_delivery" {
		t.Fatal("selected proof did not preserve pending original owner", reconciliation, err)
	}
	path := "/v1/worker-budget?" + url.Values{"session": {report.SessionID}, "assignment": {report.AssignmentID}}.Encode()
	var budget contracts.HostBudget
	if err := f.worker.Do(context.Background(), "GET", path, nil, &budget); err != nil {
		t.Fatal("quiescence incorrectly released storage reservation", err)
	}
	ref := candidate.Files[0].Artifact
	if err := f.worker.Publish(context.Background(), ref.Digest, ref.Size, report.AssignmentID, bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	receipt := report.Receipt
	receipt.RequestID = "closed-original-candidate"
	if err := f.worker.Do(context.Background(), "POST", "/v1/candidate", contracts.CandidateReport{Receipt: receipt, Candidate: candidate}, nil); err != nil {
		t.Fatal(err)
	}
	receipt.RequestID = "closed-original-final"
	if err := f.worker.Do(context.Background(), "POST", "/v1/final", contracts.FinalReport{Receipt: receipt, Completed: []string{candidate.UnitID}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := f.worker.Do(context.Background(), "GET", path, nil, nil); err == nil {
		t.Fatal("finalized owner retained recovery growth authority")
	}
}

func TestWorkerBudgetConnectionAcquisitionHonorsCallerCancellation(t *testing.T) {
	c, _ := ingressFixture(t)
	conn, err := c.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err = c.WorkerBudget(ctx, "local", "session", "assignment")
	var lookup *WorkerBudgetLookupError
	if !errors.Is(err, context.DeadlineExceeded) || errors.As(err, &lookup) || ctx.Err() == nil {
		t.Fatal("read waited outside original caller context or changed failure stage", err, ctx.Err())
	}
}

func ScenarioWorkerBudgetHTTPBeginFailureReturnsUnavailable(t *testing.T, constructors HTTPConstructors) {
	c, _ := ingressFixture(t)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	wire := fcpWire(t, constructors.Plain(c))
	path := "/v1/worker-budget?" + url.Values{"session": {"session"}, "assignment": {"assignment"}}.Encode()
	response, err := wire.generatedWorker.HTTP.Get(wire.generatedWorker.URL + path)
	if err != nil {
		t.Fatal(err)
	}
	body, readErr := io.ReadAll(io.LimitReader(response.Body, contracts.MaxMetadataBytes+1))
	closeErr := response.Body.Close()
	if readErr != nil || closeErr != nil {
		t.Fatal("budget unavailable response did not complete", readErr, closeErr)
	}
	if response.StatusCode != http.StatusServiceUnavailable || string(body) != "worker budget unavailable\n" {
		t.Fatal("budget begin failure changed its wire mapping", response.StatusCode, string(body))
	}
}
