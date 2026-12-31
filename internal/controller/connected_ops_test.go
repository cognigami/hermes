package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"testing"

	"hermes/internal/contracts"
)

func TestSubmitOperationRetainsLegacyReplay(t *testing.T) {
	c, cfg := ingressFixture(t)
	ctx := context.Background()
	request := oneSubmission("operation-submission")
	original, err := c.mutate(ctx, "operator", request.RequestID, request, func(tx *sql.Tx) (any, error) {
		return c.submit(tx, request)
	})
	if err != nil {
		t.Fatal(err)
	}
	// A historical outcome is opaque transport data, not a record to re-encode.
	original = append(original, '\n')
	if _, err = c.db.Exec("UPDATE requests SET outcome=? WHERE principal='operator' AND id=?", original, request.RequestID); err != nil {
		t.Fatal(err)
	}
	if got, err := c.Submit(ctx, request); err != nil || !bytes.Equal(got, original) {
		t.Fatal("legacy submission was not replayed byte-for-byte", err)
	}
	changed := request
	changed.RunID = "different-run"
	if _, err = c.Submit(ctx, changed); err == nil {
		t.Fatal("changed body accepted with original request ID")
	}
	fresh := request
	fresh.RequestID += "-fresh"
	if _, err = c.Submit(ctx, fresh); err == nil {
		t.Fatal("fresh duplicate submission bypassed run validation")
	}
	if ingressCount(t, c, "requests") != 1 || ingressCount(t, c, "runs") != 1 {
		t.Fatal("replay or rejection changed submission history")
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	c = ingressOpen(t, cfg)
	if got, err := c.Submit(ctx, request); err != nil || !bytes.Equal(got, original) {
		t.Fatal("exact submission replay lost on reopen", err)
	}
}

func operationReceipt(a contracts.Assignment, id string) contracts.Receipt {
	return contracts.Receipt{SchemaVersion: 1, RequestID: id, WorkerID: a.WorkerID, SessionID: a.SessionID, AssignmentID: a.AssignmentID}
}

func TestReceiveOperationOriginalBindingAndReplay(t *testing.T) {
	c, _ := ingressFixture(t)
	ctx := context.Background()
	a := ingressAssignment(t, c, "operation-receipt")
	request := operationReceipt(a, "receipt")
	original, err := c.mutate(ctx, "worker:"+request.WorkerID, request.RequestID, request, func(tx *sql.Tx) (any, error) {
		if _, err := c.bound(tx, request); err != nil {
			return nil, err
		}
		_, err := tx.Exec("UPDATE assignments SET receipt=1 WHERE id=?", request.AssignmentID)
		return contracts.Acknowledgment{SchemaVersion: 1, Received: true}, err
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"worker", "session", "assignment", "schema"} {
		t.Run(field, func(t *testing.T) {
			changed := request
			switch field {
			case "worker":
				changed.WorkerID = "foreign"
			case "session":
				changed.SessionID = "foreign"
			case "assignment":
				changed.AssignmentID = "foreign"
			case "schema":
				changed.SchemaVersion++
			}
			if _, err := c.Receive(ctx, changed); err == nil {
				t.Fatal("changed receipt escaped original replay/binding")
			}
			changed.RequestID += "-fresh"
			if _, err := c.Receive(ctx, changed); err == nil {
				t.Fatal("fresh receipt escaped original binding")
			}
		})
	}
	// Exact replay is historical: it must not repeat fresh assignment lookup.
	a.SessionID = "replacement-session"
	if _, err = c.db.Exec("UPDATE assignments SET session=?,manifest=? WHERE id=?", a.SessionID, encoded(a), a.AssignmentID); err != nil {
		t.Fatal(err)
	}
	if got, err := c.Receive(ctx, request); err != nil || !bytes.Equal(got, original) {
		t.Fatal("fresh binding check invalidated original receipt replay", err)
	}
	fresh := request
	fresh.RequestID += "-fresh"
	if _, err = c.Receive(ctx, fresh); err == nil {
		t.Fatal("fresh receipt ignored current original binding")
	}
	if ingressCount(t, c, "requests") != 1 {
		t.Fatal("invalid receipt persisted replay history")
	}
}

func TestConnectedPilotOperationsCommitAndCancellation(t *testing.T) {
	for _, operation := range []string{"submit", "receive"} {
		for _, committed := range []bool{false, true} {
			name := operation + "/before-commit"
			if committed {
				name = operation + "/lost-committed-reply"
			}
			t.Run(name, func(t *testing.T) {
				c, _ := ingressFixture(t)
				var invoke func(context.Context) ([]byte, error)
				var applied func() bool
				if operation == "submit" {
					request := oneSubmission("operation-commit")
					invoke = func(ctx context.Context) ([]byte, error) { return c.Submit(ctx, request) }
					applied = func() bool { return ingressCount(t, c, "runs") == 1 }
				} else {
					a := ingressAssignment(t, c, "operation-commit")
					request := operationReceipt(a, "operation-commit")
					invoke = func(ctx context.Context) ([]byte, error) { return c.Receive(ctx, request) }
					applied = func() bool {
						var receipt bool
						if err := c.db.QueryRow("SELECT receipt FROM assignments WHERE id=?", a.AssignmentID).Scan(&receipt); err != nil {
							t.Fatal(err)
						}
						return receipt
					}
				}
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				if _, err := invoke(ctx); !errors.Is(err, context.Canceled) || ingressCount(t, c, "requests") != 0 || applied() {
					t.Fatal("canceled operation changed authority/history", err)
				}
				failure := errors.New("synthetic operation commit boundary failure")
				c.testCommitBoundary = func(operation string, after bool) error {
					if operation == "request" && after == committed {
						return failure
					}
					return nil
				}
				if _, err := invoke(context.Background()); err != failure {
					t.Fatal("operation hid commit failure", err)
				}
				c.testCommitBoundary = nil
				wantRequests := 0
				if committed {
					wantRequests = 1
				}
				if applied() != committed || ingressCount(t, c, "requests") != wantRequests {
					t.Fatal("mutation and replay outcome did not commit/roll back together")
				}
				outcome, err := invoke(context.Background())
				if err != nil || !applied() || ingressCount(t, c, "requests") != 1 {
					t.Fatal("original operation could not safely retry", err)
				}
				replayed, err := invoke(context.Background())
				if err != nil || !bytes.Equal(outcome, replayed) {
					t.Fatal("retry changed exact operation outcome", err)
				}
			})
		}
	}
}
