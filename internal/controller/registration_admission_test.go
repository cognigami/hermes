package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

func TestFreshRegistrationRequiresFullSpoolTotal(t *testing.T) {
	f := setup(t)
	var stored []byte
	if err := f.c.db.QueryRow("SELECT manifest FROM host_observations WHERE host_id='local'").Scan(&stored); err != nil {
		t.Fatal(err)
	}
	var original contracts.WorkerRegistration
	if err := json.Unmarshal(stored, &original); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name     string
		present  bool
		total    any
		closed   int64
		accepted bool
	}{
		{name: "omitted"},
		{name: "null", present: true},
		{name: "negative", present: true, total: int64(-1)},
		{name: "below-closed", present: true, total: int64(0), closed: 1},
		{name: "explicit-zero", present: true, total: int64(0), accepted: true},
		{name: "full-ledger", present: true, total: int64(9), closed: 3, accepted: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var before []byte
			if err := f.c.db.QueryRow("SELECT manifest FROM host_observations WHERE host_id='local'").Scan(&before); err != nil {
				t.Fatal(err)
			}
			accounts, requests := ingressCount(t, f.c, "worker_spool_accounts"), ingressCount(t, f.c, "requests")
			id := "registration-total-" + test.name
			body := map[string]any{
				"schema_version": 1, "request_id": id, "worker_id": original.WorkerID,
				"session_id": id, "host_id": original.HostID, "observed": original.Observed,
				"goos": original.GOOS, "goarch": original.GOARCH, "retained_spool_bytes": test.closed,
			}
			if test.present {
				body["total_spool_bytes"] = test.total
			}
			var budget contracts.HostBudget
			err := f.worker.Do(context.Background(), "POST", "/v1/register", body, &budget)
			if test.accepted {
				if err != nil || budget.Approval.WorkerID != original.WorkerID {
					t.Fatal("current registration rejected", budget, err)
				}
				var after []byte
				if err := f.c.db.QueryRow("SELECT manifest FROM host_observations WHERE host_id='local'").Scan(&after); err != nil {
					t.Fatal(err)
				}
				var got contracts.WorkerRegistration
				if err := json.Unmarshal(after, &got); err != nil || got.TotalSpoolBytes == nil || *got.TotalSpoolBytes != test.total.(int64) || got.RetainedSpoolBytes != test.closed {
					t.Fatal("full-ledger observation not retained", got, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "invalid total retained spool accounting") {
				t.Fatal("invalid total not rejected at admission", err)
			}
			var after []byte
			if err := f.c.db.QueryRow("SELECT manifest FROM host_observations WHERE host_id='local'").Scan(&after); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) || ingressCount(t, f.c, "worker_spool_accounts") != accounts || ingressCount(t, f.c, "requests") != requests {
				t.Fatal("rejected registration changed observation, spool account or cached outcomes")
			}
		})
	}
}

func TestHistoricalRegistrationReplayPreservesOriginalOutcome(t *testing.T) {
	ctx := context.Background()
	c, cfg := ingressFixture(t)
	seedFixtureInventory(t, c)
	var body []byte
	if err := c.db.QueryRow("SELECT manifest FROM host_observations WHERE host_id='local'").Scan(&body); err != nil {
		t.Fatal(err)
	}
	var legacy contracts.WorkerRegistration
	if err := json.Unmarshal(body, &legacy); err != nil {
		t.Fatal(err)
	}
	legacy.RequestID = "original-nil-total-registration"
	legacy.TotalSpoolBytes = nil
	// Construct a private pre-upgrade observation plus its committed original
	// receipt. Production admission must not recreate this missing evidence.
	prior, err := c.mutate(ctx, "worker:local", legacy.RequestID, legacy, func(tx *sql.Tx) (any, error) {
		if _, err := tx.Exec("UPDATE host_observations SET manifest=? WHERE host_id='local'", encoded(legacy)); err != nil {
			return nil, err
		}
		policy, err := c.policy(tx)
		if err != nil {
			return nil, err
		}
		return c.hostBudget(tx, policy, legacy.WorkerID, legacy.SessionID)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = ingressOpen(t, cfg)
	replay, err := c.mutate(ctx, "worker:local", legacy.RequestID, legacy, func(tx *sql.Tx) (any, error) { return c.registerHost(tx, legacy) })
	if err != nil || !bytes.Equal(prior, replay) {
		t.Fatal("original registration receipt did not survive restart", err)
	}
	current := legacy
	current.TotalSpoolBytes = new(int64)
	if _, err := c.mutate(ctx, "worker:local", current.RequestID, current, func(tx *sql.Tx) (any, error) { return c.registerHost(tx, current) }); err == nil || !strings.Contains(err.Error(), "request ID reused with different body") {
		t.Fatal("nil-to-zero changed-body replay accepted", err)
	}
	current.RequestID = "current-full-ledger-registration"
	if _, err := c.mutate(ctx, "worker:local", current.RequestID, current, func(tx *sql.Tx) (any, error) { return c.registerHost(tx, current) }); err != nil {
		t.Fatal(err)
	}
	replay, err = c.mutate(ctx, "worker:local", legacy.RequestID, legacy, func(tx *sql.Tx) (any, error) { return c.registerHost(tx, legacy) })
	if err != nil || !bytes.Equal(prior, replay) {
		t.Fatal("later registration changed original cached outcome", err)
	}
	if err := c.db.QueryRow("SELECT manifest FROM host_observations WHERE host_id='local'").Scan(&body); err != nil {
		t.Fatal(err)
	}
	var observed contracts.WorkerRegistration
	if err := json.Unmarshal(body, &observed); err != nil || observed.RequestID != current.RequestID || observed.TotalSpoolBytes == nil {
		t.Fatal("old cached receipt overwrote current observation", observed, err)
	}
}

func TestHistoricalRegistrationCannotAdmitFreshWorkButPollReplayRemains(t *testing.T) {
	ctx := context.Background()
	c, _ := ingressFixture(t)
	seedFixtureInventory(t, c)
	var body []byte
	if err := c.db.QueryRow("SELECT manifest FROM host_observations WHERE host_id='local'").Scan(&body); err != nil {
		t.Fatal(err)
	}
	var registered contracts.WorkerRegistration
	if err := json.Unmarshal(body, &registered); err != nil {
		t.Fatal(err)
	}
	registered.TotalSpoolBytes = nil
	if _, err := c.db.Exec("UPDATE host_observations SET manifest=? WHERE host_id='local'", encoded(registered)); err != nil {
		t.Fatal(err)
	}
	submission := oneSubmission("registration-admission")
	if _, err := c.mutate(ctx, "operator", submission.RequestID, submission, func(tx *sql.Tx) (any, error) { return c.submit(tx, submission) }); err != nil {
		t.Fatal(err)
	}
	poll := contracts.PollRequest{SchemaVersion: 1, RequestID: "original-pending-poll", WorkerID: registered.WorkerID, SessionID: registered.SessionID}
	outcome, err := c.mutate(ctx, "worker:local", poll.RequestID, poll, func(tx *sql.Tx) (any, error) { return c.poll(tx, poll) })
	if err != nil {
		t.Fatal(err)
	}
	var work contracts.Work
	if err := json.Unmarshal(outcome, &work); err != nil || work.Assignment != nil {
		t.Fatal("historical missing-total observation admitted new work", work, err)
	}
	var attempts, cached int
	if err := c.db.QueryRow("SELECT coalesce(sum(attempts),0) FROM unit_attempts").Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if err := c.db.QueryRow("SELECT count(*) FROM requests WHERE principal='worker:local' AND id=?", poll.RequestID).Scan(&cached); err != nil {
		t.Fatal(err)
	}
	if attempts != 0 || cached != 0 || ingressCount(t, c, "assignments") != 0 || ingressCount(t, c, "allocation_reservations") != 0 {
		t.Fatal("blocked fresh selection consumed ownership, attempt, allocation or poll outcome")
	}
	registered.RequestID = "refresh-full-ledger"
	registered.TotalSpoolBytes = new(int64)
	if _, err := c.mutate(ctx, "worker:local", registered.RequestID, registered, func(tx *sql.Tx) (any, error) { return c.registerHost(tx, registered) }); err != nil {
		t.Fatal(err)
	}
	outcome, err = c.mutate(ctx, "worker:local", poll.RequestID, poll, func(tx *sql.Tx) (any, error) { return c.poll(tx, poll) })
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(outcome, &work); err != nil || work.Assignment == nil {
		t.Fatal("actual current registration did not restore fresh eligibility", work, err)
	}
	// Retained originals can carry a historical nil-total observation. Exact
	// cached work and original budget/reconcile must not acquire a new gate.
	registered.TotalSpoolBytes = nil
	if _, err := c.db.Exec("UPDATE host_observations SET manifest=? WHERE host_id='local'", encoded(registered)); err != nil {
		t.Fatal(err)
	}
	replay, err := c.mutate(ctx, "worker:local", poll.RequestID, poll, func(tx *sql.Tx) (any, error) { return c.poll(tx, poll) })
	if err != nil || !bytes.Equal(outcome, replay) || ingressCount(t, c, "assignments") != 1 {
		t.Fatal("original cached poll was revoked or duplicated", err)
	}
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.retainedWorkerBudget(tx, registered.WorkerID, registered.SessionID, work.Assignment.AssignmentID)
	tx.Rollback()
	if err != nil {
		t.Fatal("historical original budget became unreadable", err)
	}
	digest, err := contracts.Digest(*work.Assignment)
	if err != nil {
		t.Fatal(err)
	}
	report := contracts.ReconcileRequest{Receipt: contracts.Receipt{SchemaVersion: 1, RequestID: "historical-original-reconcile", WorkerID: registered.WorkerID, SessionID: registered.SessionID, AssignmentID: work.Assignment.AssignmentID}, Revision: 1, AssignmentDigest: digest}
	if _, err := c.mutate(ctx, "worker:local", report.RequestID, report, func(tx *sql.Tx) (any, error) { return c.reconcile(tx, report) }); err != nil {
		t.Fatal("historical original reconcile blocked", err)
	}
}
