package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"

	"hermes/internal/contracts"
)

func admissionStoredRegistration(t *testing.T, c *Controller) contracts.WorkerRegistration {
	t.Helper()
	var body []byte
	if err := c.db.QueryRow("SELECT manifest FROM host_observations WHERE host_id='local'").Scan(&body); err != nil {
		t.Fatal(err)
	}
	var registration contracts.WorkerRegistration
	if err := json.Unmarshal(body, &registration); err != nil {
		t.Fatal(err)
	}
	return registration
}

func TestRegisterWorkerOperationValidationAndReplay(t *testing.T) {
	c, _ := ingressFixture(t)
	seedFixtureInventory(t, c)
	ctx := context.Background()
	request := admissionStoredRegistration(t, c)
	request.RequestID = "operation-registration"
	request.SessionID = "operation-session"
	// Zero-byte, zero-revision fixture inventory creates no spool account.
	// A newer revision makes this registration exercise account persistence.
	request.SpoolRevision = 1
	for _, field := range []string{"schema", "worker", "host", "session", "total", "spool-revision"} {
		t.Run(field, func(t *testing.T) {
			invalid := request
			switch field {
			case "schema":
				invalid.SchemaVersion++
			case "worker":
				invalid.WorkerID = "foreign"
			case "host":
				invalid.HostID = "foreign"
			case "session":
				invalid.SessionID = ""
			case "total":
				invalid.TotalSpoolBytes = nil
			case "spool-revision":
				invalid.SpoolRevision = -1
			}
			before := encoded(admissionStoredRegistration(t, c))
			if _, err := c.RegisterWorker(ctx, invalid); err == nil {
				t.Fatal("invalid registration accepted")
			}
			if !bytes.Equal(before, encoded(admissionStoredRegistration(t, c))) || ingressCount(t, c, "worker_spool_accounts") != 0 || ingressCount(t, c, "requests") != 0 {
				t.Fatal("rejected registration changed observation, spool account or history")
			}
		})
	}
	outcome, err := c.RegisterWorker(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	var budget contracts.HostBudget
	if err := json.Unmarshal(outcome, &budget); err != nil || budget.Approval.WorkerID != request.WorkerID {
		t.Fatal("registration returned wrong budget", budget, err)
	}
	// Stored outcomes are opaque bytes, including historical formatting.
	outcome = append(outcome, '\n')
	if _, err := c.db.Exec("UPDATE requests SET outcome=? WHERE principal=? AND id=?", outcome, "worker:"+request.WorkerID, request.RequestID); err != nil {
		t.Fatal(err)
	}
	newer := request
	newer.RequestID += "-newer"
	newer.SessionID += "-newer"
	if _, err := c.RegisterWorker(ctx, newer); err != nil {
		t.Fatal(err)
	}
	if replay, err := c.RegisterWorker(ctx, request); err != nil || !bytes.Equal(outcome, replay) {
		t.Fatal("registration did not replay exact original bytes", err)
	}
	if got := admissionStoredRegistration(t, c); got.RequestID != newer.RequestID || got.SessionID != newer.SessionID {
		t.Fatal("replay replaced current host observation", got)
	}
	changed := request
	changed.SessionID = "changed-body"
	if _, err := c.RegisterWorker(ctx, changed); err == nil {
		t.Fatal("changed registration body reused original request ID")
	}
	if ingressCount(t, c, "requests") != 2 || ingressCount(t, c, "worker_spool_accounts") != 2 {
		t.Fatal("replay or conflict changed durable registration history")
	}
}

func TestPollOperationEmptyThenExactReplay(t *testing.T) {
	c, cfg := ingressFixture(t)
	seedFixtureInventory(t, c)
	ctx := context.Background()
	registration := admissionStoredRegistration(t, c)
	request := contracts.PollRequest{SchemaVersion: 1, RequestID: "operation-poll", WorkerID: registration.WorkerID, SessionID: registration.SessionID, SpoolRevision: 1, InventoryRevision: 1}
	outcome, err := c.Poll(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	var work contracts.Work
	if err := json.Unmarshal(outcome, &work); err != nil || work.Assignment != nil {
		t.Fatal("empty controller returned an assignment", work, err)
	}
	if ingressCount(t, c, "requests") != 0 || ingressCount(t, c, "assignments") != 0 {
		t.Fatal("empty poll retained a permanent outcome or assignment")
	}
	if ingressCount(t, c, "worker_spool_accounts") != 0 {
		t.Fatal("empty poll persisted a spool observation")
	}
	if _, err := c.Submit(ctx, oneSubmission("operation-poll")); err != nil {
		t.Fatal(err)
	}
	outcome, err = c.Poll(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(outcome, &work); err != nil || work.Assignment == nil || work.Assignment.WorkerID != request.WorkerID || work.Assignment.SessionID != request.SessionID {
		t.Fatal("same poll ID did not acquire newly available work", work, err)
	}
	outcome = append(outcome, '\n')
	if _, err := c.db.Exec("UPDATE requests SET outcome=? WHERE principal=? AND id=?", outcome, "worker:"+request.WorkerID, request.RequestID); err != nil {
		t.Fatal(err)
	}
	changed := request
	changed.SpoolRevision++
	if _, err := c.Poll(ctx, changed); err == nil {
		t.Fatal("changed poll body reused original request ID")
	}
	fresh := request
	fresh.RequestID += "-fresh"
	if _, err := c.Poll(ctx, fresh); err == nil {
		t.Fatal("fresh poll ignored unresolved original retained inventory")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = ingressOpen(t, cfg)
	if replay, err := c.Poll(ctx, request); err != nil || !bytes.Equal(outcome, replay) {
		t.Fatal("original poll did not replay byte-for-byte after reopen", err)
	}
	for _, table := range []string{"assignments", "owners", "members", "allocation_reservations", "assignment_unit_charges"} {
		if ingressCount(t, c, table) != 1 {
			t.Fatal("poll replay duplicated issuance", table)
		}
	}
	if ingressCount(t, c, "requests") != 2 {
		t.Fatal("rejected or replayed polls changed request history")
	}
}

func TestAdmissionOperationsCommitAndCancellation(t *testing.T) {
	for _, operation := range []string{"registration", "poll"} {
		for _, committed := range []bool{false, true} {
			name := operation + "/before-commit"
			if committed {
				name = operation + "/lost-committed-reply"
			}
			t.Run(name, func(t *testing.T) {
				c, _ := ingressFixture(t)
				seedFixtureInventory(t, c)
				registration := admissionStoredRegistration(t, c)
				var invoke func(context.Context) ([]byte, error)
				var assertState func(bool)
				boundary := "request"
				if operation == "registration" {
					original := encoded(registration)
					registration.RequestID = "operation-commit-registration"
					registration.SessionID = "operation-commit-session"
					registration.SpoolRevision = 1
					invoke = func(ctx context.Context) ([]byte, error) { return c.RegisterWorker(ctx, registration) }
					assertState = func(applied bool) {
						want, accounts := original, 0
						if applied {
							want, accounts = encoded(registration), 1
						}
						if !bytes.Equal(encoded(admissionStoredRegistration(t, c)), want) || ingressCount(t, c, "worker_spool_accounts") != accounts {
							t.Fatal("registration observation and spool account did not commit/roll back together")
						}
					}
				} else {
					boundary = "assignment"
					if _, err := c.Submit(context.Background(), oneSubmission("operation-commit-poll")); err != nil {
						t.Fatal(err)
					}
					poll := contracts.PollRequest{SchemaVersion: 1, RequestID: "operation-commit-poll", WorkerID: registration.WorkerID, SessionID: registration.SessionID, SpoolRevision: 1, InventoryRevision: 1}
					invoke = func(ctx context.Context) ([]byte, error) { return c.Poll(ctx, poll) }
					assertState = func(applied bool) {
						want := 0
						if applied {
							want = 1
						}
						for _, table := range []string{"assignments", "owners", "members", "allocation_reservations", "assignment_unit_charges"} {
							if ingressCount(t, c, table) != want {
								t.Fatal("partial assignment issuance", table, "want", want)
							}
						}
						var attempts, spoolRevision, inventoryRevision int
						if err := c.db.QueryRow("SELECT coalesce(sum(attempts),0) FROM unit_attempts").Scan(&attempts); err != nil {
							t.Fatal(err)
						}
						err := c.db.QueryRow("SELECT spool_revision,inventory_revision FROM worker_spool_accounts WHERE host_id='local' AND session_id=?", poll.SessionID).Scan(&spoolRevision, &inventoryRevision)
						if applied {
							if err != nil || spoolRevision != 1 || inventoryRevision != 1 {
								t.Fatal("spool observation did not commit with assignment", spoolRevision, inventoryRevision, err)
							}
						} else if !errors.Is(err, sql.ErrNoRows) {
							t.Fatal("uncommitted poll did not preserve absent spool observation", err)
						}
						if attempts != want {
							t.Fatal("attempt charge did not commit with assignment", attempts, "want", want)
						}
					}
				}
				beforeRequests := ingressCount(t, c, "requests")
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				if _, err := invoke(ctx); !errors.Is(err, context.Canceled) {
					t.Fatal("canceled operation did not retain cancellation", err)
				}
				assertState(false)
				if ingressCount(t, c, "requests") != beforeRequests {
					t.Fatal("canceled operation stored replay outcome")
				}
				failure := errors.New("synthetic admission commit boundary failure")
				c.testCommitBoundary = func(operation string, after bool) error {
					if operation == boundary && after == committed {
						return failure
					}
					return nil
				}
				if _, err := invoke(context.Background()); err != failure {
					t.Fatal("operation hid commit failure", err)
				}
				c.testCommitBoundary = nil
				assertState(committed)
				wantRequests := beforeRequests
				if committed {
					wantRequests++
				}
				if ingressCount(t, c, "requests") != wantRequests {
					t.Fatal("replay outcome did not commit/roll back with mutation")
				}
				outcome, err := invoke(context.Background())
				if err != nil {
					t.Fatal("original operation could not retry", err)
				}
				assertState(true)
				replay, err := invoke(context.Background())
				if err != nil || !bytes.Equal(outcome, replay) || ingressCount(t, c, "requests") != beforeRequests+1 {
					t.Fatal("retry did not preserve exact outcome and single issuance", err)
				}
				assertState(true)
			})
		}
	}
}
