package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"hermes/internal/contracts"
)

func reportOperationWork(t *testing.T) (*Controller, contracts.Work) {
	t.Helper()
	c, _ := ingressFixture(t)
	seedFixtureInventory(t, c)
	ctx := context.Background()
	if _, err := c.Submit(ctx, oneSubmission("report-operation")); err != nil {
		t.Fatal(err)
	}
	outcome, err := c.Poll(ctx, contracts.PollRequest{SchemaVersion: 1, RequestID: "report-operation-poll", WorkerID: "local", SessionID: "fixture-inventory"})
	if err != nil {
		t.Fatal(err)
	}
	var work contracts.Work
	if err := json.Unmarshal(outcome, &work); err != nil || work.Assignment == nil || len(work.Units) != 1 {
		t.Fatal("fixture did not reserve one unit", work, err)
	}
	return c, work
}

func reportCandidateRequest(t *testing.T, c *Controller, work contracts.Work) contracts.CandidateReport {
	t.Helper()
	candidate, body := singleCandidate(*work.Assignment, work.Units[0])
	ref := candidate.Files[0].Artifact
	if err := c.PublishArtifact(context.Background(), ref.Digest, ref.Size, work.Assignment.AssignmentID, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	return contracts.CandidateReport{Receipt: operationReceipt(*work.Assignment, "report-candidate"), Candidate: candidate}
}

func reportResourceRequest(t *testing.T, a contracts.Assignment) contracts.ResourceStop {
	t.Helper()
	digest, err := contracts.Digest(a.Allocation)
	if err != nil {
		t.Fatal(err)
	}
	return contracts.ResourceStop{Receipt: operationReceipt(a, "report-resource"), Kind: "spool_exhausted", Source: "synthetic_test_event", Phase: "prepare", AllocationDigest: digest, KnownInadequateLimit: a.Allocation.Resources.SpoolBytes, EvidenceReference: "supplied synthetic preparation pressure"}
}

func reportAssertAccounting(t *testing.T, c *Controller, a contracts.Assignment, attempts, refunded, owners int) {
	t.Helper()
	var gotAttempts, used, gotRefunded, gotOwners int
	if err := c.db.QueryRow("SELECT attempts FROM unit_attempts WHERE run_id=? AND unit_id=?", a.RunID, a.Units[0].UnitID).Scan(&gotAttempts); err != nil {
		t.Fatal(err)
	}
	if err := c.db.QueryRow("SELECT used_at_issue,refunded FROM assignment_unit_charges WHERE assignment_id=? AND unit_id=?", a.AssignmentID, a.Units[0].UnitID).Scan(&used, &gotRefunded); err != nil {
		t.Fatal(err)
	}
	if err := c.db.QueryRow("SELECT count(*) FROM owners WHERE assignment_id=?", a.AssignmentID).Scan(&gotOwners); err != nil {
		t.Fatal(err)
	}
	if gotAttempts != attempts || used != 1 || gotRefunded != refunded || gotOwners != owners {
		t.Fatal("report changed original attempt/charge/ownership accounting", gotAttempts, used, gotRefunded, gotOwners, "want", attempts, 1, refunded, owners)
	}
	// Neither a raw ACK nor a final inventory is canonical acceptance or proof
	// that the worker's retained allocation may be erased.
	if ingressCount(t, c, "acceptances") != 0 || ingressCount(t, c, "allocation_reservations") != 1 || ingressCount(t, c, "assignment_controls") != 0 {
		t.Fatal("report accepted a result, released retained capacity or drained execution")
	}
}

func reportHistoricalOutcome(t *testing.T, c *Controller, receipt contracts.Receipt, outcome []byte) []byte {
	t.Helper()
	outcome = append(outcome, '\n')
	result, err := c.db.Exec("UPDATE requests SET outcome=? WHERE principal=? AND id=?", outcome, "worker:"+receipt.WorkerID, receipt.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	if rows, err := result.RowsAffected(); err != nil || rows != 1 {
		t.Fatal("report did not use original worker replay namespace", rows, err)
	}
	return outcome
}

func reportReplaceSession(t *testing.T, c *Controller, a contracts.Assignment) {
	t.Helper()
	a.SessionID = "replacement-session"
	if _, err := c.db.Exec("UPDATE assignments SET session=?,manifest=? WHERE id=?", a.SessionID, encoded(a), a.AssignmentID); err != nil {
		t.Fatal(err)
	}
}

func TestReportCandidateOperationBindingAndReplay(t *testing.T) {
	c, work := reportOperationWork(t)
	ctx := context.Background()
	request := reportCandidateRequest(t, c, work)
	for _, field := range []string{"schema", "worker", "session", "assignment", "unit", "spec", "candidate-assignment", "attempt"} {
		t.Run(field, func(t *testing.T) {
			invalid := request
			switch field {
			case "schema":
				invalid.SchemaVersion++
			case "worker":
				invalid.WorkerID = "foreign"
			case "session":
				invalid.SessionID = "foreign"
			case "assignment":
				invalid.AssignmentID = "foreign"
			case "unit":
				invalid.Candidate.UnitID = "foreign"
			case "spec":
				invalid.Candidate.SpecDigest = contracts.Hash([]byte("foreign"))
			case "candidate-assignment":
				invalid.Candidate.AssignmentID = "foreign"
			case "attempt":
				invalid.Candidate.AttemptID = "foreign"
			}
			if _, err := c.ReportCandidate(ctx, invalid); err == nil {
				t.Fatal("unbound candidate accepted", field)
			}
		})
	}
	if ingressCount(t, c, "requests") != 2 || ingressCount(t, c, "candidates") != 0 || ingressCount(t, c, "candidate_files") != 0 {
		t.Fatal("invalid candidate changed result or replay history")
	}
	outcome, err := c.ReportCandidate(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	var ack contracts.Acknowledgment
	digest, err := contracts.Digest(request.Candidate)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(outcome, &ack); err != nil || ack.RawPublished != digest {
		t.Fatal("candidate did not return its raw ACK", ack, err)
	}
	reportAssertAccounting(t, c, *work.Assignment, 1, 0, 1)
	changed := request
	changed.Candidate.Outcome = "failed"
	if _, err := c.ReportCandidate(ctx, changed); err == nil {
		t.Fatal("changed candidate body reused original request ID")
	}
	outcome = reportHistoricalOutcome(t, c, request.Receipt, outcome)
	reportReplaceSession(t, c, *work.Assignment)
	if replay, err := c.ReportCandidate(ctx, request); err != nil || !bytes.Equal(outcome, replay) {
		t.Fatal("fresh binding check or encoding changed candidate replay", err)
	}
	request.RequestID += "-fresh"
	if _, err := c.ReportCandidate(ctx, request); err == nil {
		t.Fatal("fresh candidate ignored assignment binding")
	}
	if ingressCount(t, c, "requests") != 3 || ingressCount(t, c, "candidates") != 1 || ingressCount(t, c, "candidate_files") != 1 {
		t.Fatal("candidate replay duplicated history or raw result")
	}
	reportAssertAccounting(t, c, *work.Assignment, 1, 0, 1)
}

func TestReportFinalOperationBindingAndReplay(t *testing.T) {
	c, work := reportOperationWork(t)
	ctx := context.Background()
	request := contracts.FinalReport{Receipt: operationReceipt(*work.Assignment, "report-final"), NeverStarted: []string{work.Units[0].UnitID}}
	for _, field := range []string{"schema", "worker", "session", "assignment", "incomplete", "unpublished"} {
		t.Run(field, func(t *testing.T) {
			invalid := request
			switch field {
			case "schema":
				invalid.SchemaVersion++
			case "worker":
				invalid.WorkerID = "foreign"
			case "session":
				invalid.SessionID = "foreign"
			case "assignment":
				invalid.AssignmentID = "foreign"
			case "incomplete":
				invalid.NeverStarted = nil
			case "unpublished":
				invalid.Completed, invalid.NeverStarted = invalid.NeverStarted, nil
			}
			if _, err := c.ReportFinal(ctx, invalid); err == nil {
				t.Fatal("invalid final accepted", field)
			}
		})
	}
	reportAssertAccounting(t, c, *work.Assignment, 1, 0, 1)
	outcome, err := c.ReportFinal(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	var ack contracts.Acknowledgment
	if err := json.Unmarshal(outcome, &ack); err != nil || !ack.Quiescent {
		t.Fatal("final did not return quiescence ACK", ack, err)
	}
	reportAssertAccounting(t, c, *work.Assignment, 0, 1, 0)
	changed := request
	changed.Interrupted, changed.NeverStarted = changed.NeverStarted, nil
	if _, err := c.ReportFinal(ctx, changed); err == nil {
		t.Fatal("changed final body reused original request ID")
	}
	changed.RequestID += "-fresh"
	if _, err := c.ReportFinal(ctx, changed); err == nil {
		t.Fatal("conflicting fresh final changed original inventory")
	}
	outcome = reportHistoricalOutcome(t, c, request.Receipt, outcome)
	reportReplaceSession(t, c, *work.Assignment)
	if replay, err := c.ReportFinal(ctx, request); err != nil || !bytes.Equal(outcome, replay) {
		t.Fatal("fresh binding check or encoding changed final replay", err)
	}
	request.RequestID += "-fresh"
	if _, err := c.ReportFinal(ctx, request); err == nil {
		t.Fatal("fresh final ignored assignment binding")
	}
	if ingressCount(t, c, "requests") != 3 {
		t.Fatal("invalid/replayed final changed replay history")
	}
	reportAssertAccounting(t, c, *work.Assignment, 0, 1, 0)
}

func TestReportResourceStopOperationBindingAndReplay(t *testing.T) {
	c, work := reportOperationWork(t)
	ctx := context.Background()
	request := reportResourceRequest(t, *work.Assignment)
	for _, field := range []string{"schema", "worker", "session", "assignment", "allocation", "limit", "source", "phase"} {
		t.Run(field, func(t *testing.T) {
			invalid := request
			switch field {
			case "schema":
				invalid.SchemaVersion++
			case "worker":
				invalid.WorkerID = "foreign"
			case "session":
				invalid.SessionID = "foreign"
			case "assignment":
				invalid.AssignmentID = "foreign"
			case "allocation":
				invalid.AllocationDigest = contracts.Hash([]byte("foreign"))
			case "limit":
				invalid.KnownInadequateLimit++
			case "source":
				invalid.Source = "unqualified"
			case "phase":
				invalid.Phase = "unit"
			}
			if _, err := c.ReportResourceStop(ctx, invalid); err == nil {
				t.Fatal("unbound resource cause accepted", field)
			}
		})
	}
	if ingressCount(t, c, "requests") != 2 || ingressCount(t, c, "resource_failures") != 0 {
		t.Fatal("invalid resource cause changed evidence/history")
	}
	outcome, err := c.ReportResourceStop(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	var ack contracts.Acknowledgment
	if err := json.Unmarshal(outcome, &ack); err != nil || !ack.Received {
		t.Fatal("resource cause did not return received ACK", ack, err)
	}
	reportAssertAccounting(t, c, *work.Assignment, 1, 0, 1)
	changed := request
	changed.EvidenceReference += "-changed"
	if _, err := c.ReportResourceStop(ctx, changed); err == nil {
		t.Fatal("changed resource body reused original request ID")
	}
	changed.RequestID += "-fresh"
	if _, err := c.ReportResourceStop(ctx, changed); err == nil {
		t.Fatal("fresh conflicting cause replaced immutable attempt evidence")
	}
	// Resource-failed never-started units retain their charged attempt on final.
	final := contracts.FinalReport{Receipt: operationReceipt(*work.Assignment, "resource-final"), NeverStarted: []string{work.Units[0].UnitID}}
	if _, err := c.ReportFinal(ctx, final); err != nil {
		t.Fatal(err)
	}
	reportAssertAccounting(t, c, *work.Assignment, 1, 0, 0)
	outcome = reportHistoricalOutcome(t, c, request.Receipt, outcome)
	reportReplaceSession(t, c, *work.Assignment)
	if replay, err := c.ReportResourceStop(ctx, request); err != nil || !bytes.Equal(outcome, replay) {
		t.Fatal("fresh binding check or encoding changed resource replay", err)
	}
	request.RequestID += "-fresh"
	if _, err := c.ReportResourceStop(ctx, request); err == nil {
		t.Fatal("fresh resource report ignored original binding")
	}
	if ingressCount(t, c, "requests") != 4 || ingressCount(t, c, "resource_failures") != 1 {
		t.Fatal("resource replay duplicated cause/history")
	}
	reportAssertAccounting(t, c, *work.Assignment, 1, 0, 0)
}

func TestReportOperationsCommitAndCancellation(t *testing.T) {
	for _, operation := range []string{"candidate", "final", "resource-stop"} {
		for _, committed := range []bool{false, true} {
			name := operation + "/before-commit"
			if committed {
				name = operation + "/lost-committed-reply"
			}
			t.Run(name, func(t *testing.T) {
				c, work := reportOperationWork(t)
				a := *work.Assignment
				boundary := "request"
				var invoke func(context.Context) ([]byte, error)
				switch operation {
				case "candidate":
					request := reportCandidateRequest(t, c, work)
					boundary = "candidate"
					invoke = func(ctx context.Context) ([]byte, error) { return c.ReportCandidate(ctx, request) }
				case "final":
					request := contracts.FinalReport{Receipt: operationReceipt(a, "report-final"), NeverStarted: []string{work.Units[0].UnitID}}
					invoke = func(ctx context.Context) ([]byte, error) { return c.ReportFinal(ctx, request) }
				case "resource-stop":
					request := reportResourceRequest(t, a)
					invoke = func(ctx context.Context) ([]byte, error) { return c.ReportResourceStop(ctx, request) }
				}
				assertState := func(applied bool) {
					t.Helper()
					attempts, refunded, owners := 1, 0, 1
					candidates, failures := 0, 0
					if applied {
						switch operation {
						case "candidate":
							candidates = 1
						case "final":
							attempts, refunded, owners = 0, 1, 0
						case "resource-stop":
							failures = 1
						}
					}
					reportAssertAccounting(t, c, a, attempts, refunded, owners)
					if ingressCount(t, c, "candidates") != candidates || ingressCount(t, c, "candidate_files") != candidates || ingressCount(t, c, "resource_failures") != failures {
						t.Fatal("partial report result/evidence persistence")
					}
					var final []byte
					if err := c.db.QueryRow("SELECT final FROM assignments WHERE id=?", a.AssignmentID).Scan(&final); err != nil {
						t.Fatal(err)
					}
					if (final != nil) != (applied && operation == "final") {
						t.Fatal("final inventory did not commit/roll back with accounting")
					}
					var reason string
					if err := c.db.QueryRow("SELECT reason FROM unit_attempts WHERE run_id=? AND unit_id=?", a.RunID, a.Units[0].UnitID).Scan(&reason); err != nil {
						t.Fatal(err)
					}
					if operation == "resource-stop" && ((applied && reason != "resource: waiting quiescence") || (!applied && reason != "")) {
						t.Fatal("resource evidence and retry reason diverged", reason)
					}
				}
				beforeRequests := ingressCount(t, c, "requests")
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				if _, err := invoke(ctx); !errors.Is(err, context.Canceled) {
					t.Fatal("canceled report lost cancellation", err)
				}
				assertState(false)
				if ingressCount(t, c, "requests") != beforeRequests {
					t.Fatal("canceled report stored a replay outcome")
				}
				failure := errors.New("synthetic report commit boundary failure")
				c.testCommitBoundary = func(operation string, after bool) error {
					if operation == boundary && after == committed {
						return failure
					}
					return nil
				}
				if _, err := invoke(context.Background()); err != failure {
					t.Fatal("report hid commit boundary failure", err)
				}
				c.testCommitBoundary = nil
				assertState(committed)
				wantRequests := beforeRequests
				if committed {
					wantRequests++
				}
				if ingressCount(t, c, "requests") != wantRequests {
					t.Fatal("report and replay outcome did not commit/roll back together")
				}
				outcome, err := invoke(context.Background())
				if err != nil {
					t.Fatal("original report could not safely retry", err)
				}
				assertState(true)
				replay, err := invoke(context.Background())
				if err != nil || !bytes.Equal(outcome, replay) || ingressCount(t, c, "requests") != beforeRequests+1 {
					t.Fatal("report retry changed original outcome/history", err)
				}
				assertState(true)
			})
		}
	}
}
