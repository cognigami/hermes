package controller

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

func handoffRequest(c *Controller, id string, closed bool) contracts.ManagedPreparationControl {
	return contracts.ManagedPreparationControl{SchemaVersion: 1, RequestID: id, Generation: c.instance, ExpectedRevision: c.managedRevision, Closed: &closed}
}

func requireHandoffIntent(t *testing.T, c *Controller, revision int64, closed bool) {
	t.Helper()
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	intent, err := readManagedPreparationIntent(tx)
	if err != nil || intent.revision != revision || intent.closed != closed {
		t.Fatal("unexpected durable admission intent", intent, err)
	}
}

func requireHandoffMode(t *testing.T, c *Controller, revision int64, closed bool) contracts.ManagedPreparationStatus {
	t.Helper()
	s, err := c.ManagedPreparationStatus(context.Background())
	if err != nil || s.Revision != revision || s.Closed != closed || s.ActiveOperations != 0 || s.Drained != closed {
		t.Fatal("unexpected process-local admission mode", s, err)
	}
	return s
}

func TestManagedHandoffCloseRestartResumeKeepsNativeControlAndSchema(t *testing.T) {
	c, cfg := ingressFixture(t)
	initial := requireHandoffMode(t, c, 0, false)
	requireHandoffIntent(t, c, 0, false)
	var schemaBefore string
	if err := c.db.QueryRow("SELECT group_concat(name,',') FROM (SELECT name FROM sqlite_master WHERE type='table' ORDER BY name)").Scan(&schemaBefore); err != nil {
		t.Fatal(err)
	}
	if _, err := c.db.Exec("INSERT INTO target_controls VALUES('worker','local',7,'drain','2099-01-01T00:00:00Z')"); err != nil {
		t.Fatal(err)
	}
	closeRequest := handoffRequest(c, "planned-close", true)
	if _, err := c.ControlManagedPreparation(context.Background(), closeRequest); err != nil {
		t.Fatal(err)
	}
	requireHandoffMode(t, c, 1, true)
	requireHandoffIntent(t, c, 1, true)
	if _, err := c.ControlManagedPreparation(context.Background(), closeRequest); err != nil {
		t.Fatal("latest close replay failed", err)
	}
	requireHandoffIntent(t, c, 1, true)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = ingressOpen(t, cfg)
	s := requireHandoffMode(t, c, 0, true)
	if s.Generation == initial.Generation {
		t.Fatal("restart reused process fence")
	}
	if _, err := c.ControlManagedPreparation(context.Background(), closeRequest); !errors.Is(err, ErrManagedPreparationConflict) {
		t.Fatal("old generation acted on replacement", err)
	}
	if _, err := c.beginManagedAction(context.Background(), fixedCPUPlannedKind, ""); err != ErrManagedUnavailable {
		t.Fatal("stored close admitted managed action", err)
	}
	resume := handoffRequest(c, "fresh-generation-resume", false)
	if _, err := c.ControlManagedPreparation(context.Background(), resume); err != nil {
		t.Fatal(err)
	}
	requireHandoffMode(t, c, 1, false)
	requireHandoffIntent(t, c, 2, false)
	stale := handoffRequest(c, "stale-process-revision", true)
	stale.ExpectedRevision = 0
	if _, err := c.ControlManagedPreparation(context.Background(), stale); !errors.Is(err, ErrManagedPreparationConflict) {
		t.Fatal("stale revision changed durable mode", err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = ingressOpen(t, cfg)
	requireHandoffMode(t, c, 0, false)
	requireHandoffIntent(t, c, 2, false)
	var nativeRevision int64
	var nativeAction, cutoff, schemaAfter string
	if err := c.db.QueryRow("SELECT revision,action,terminate_at FROM target_controls WHERE kind='worker' AND target='local'").Scan(&nativeRevision, &nativeAction, &cutoff); err != nil || nativeRevision != 7 || nativeAction != "drain" || cutoff != "2099-01-01T00:00:00Z" {
		t.Fatal("managed handoff altered native control", err)
	}
	if err := c.db.QueryRow("SELECT group_concat(name,',') FROM (SELECT name FROM sqlite_master WHERE type='table' ORDER BY name)").Scan(&schemaAfter); err != nil || schemaBefore != schemaAfter {
		t.Fatal("handoff created another store", err)
	}
}

func TestManagedHandoffLegacyReceiptsDoNotMigrateAndStartupFlagStillWins(t *testing.T) {
	c, cfg := ingressFixture(t)
	legacy := handoffRequest(c, "legacy-process-local-close", true)
	status := c.managedPreparationStatusLocked()
	status.Revision, status.Closed, status.Drained = 1, true, true
	if _, err := c.db.Exec("INSERT INTO requests VALUES(?,?,?,?)", "managed-preparation-control:"+c.instance, legacy.RequestID, contracts.Hash(encoded(legacy)), encoded(status)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ControlManagedPreparation(context.Background(), legacy); !errors.Is(err, ErrManagedPreparationConflict) {
		t.Fatal("old receipt inferred durable intent", err)
	}
	requireHandoffIntent(t, c, 0, false)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = ingressOpen(t, cfg)
	requireHandoffMode(t, c, 0, false)
	requireHandoffIntent(t, c, 0, false)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	forced := cfg
	forced.ManagedPreparationClosed = true
	c = ingressOpen(t, forced)
	requireHandoffMode(t, c, 0, true)
	requireHandoffIntent(t, c, 0, false)
	if _, err := c.ControlManagedPreparation(context.Background(), handoffRequest(c, "explicit-open", false)); err != nil {
		t.Fatal(err)
	}
	requireHandoffIntent(t, c, 1, false)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = ingressOpen(t, forced)
	requireHandoffMode(t, c, 0, true)
	requireHandoffIntent(t, c, 1, false)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = ingressOpen(t, cfg)
	requireHandoffMode(t, c, 0, false)
}

func TestManagedHandoffIntentAndReceiptCommitAtomicallyAcrossRestart(t *testing.T) {
	for _, committed := range []bool{false, true} {
		name := "rollback"
		if committed {
			name = "lost-commit-ack"
		}
		t.Run(name, func(t *testing.T) {
			c, cfg := ingressFixture(t)
			r := handoffRequest(c, "atomic-planned-close", true)
			fault := errors.New("synthetic admission commit failure")
			c.testCommitBoundary = func(op string, done bool) error {
				if op == "managed-preparation-control" && done == committed {
					return fault
				}
				return nil
			}
			if _, err := c.ControlManagedPreparation(context.Background(), r); !errors.Is(err, fault) {
				t.Fatal(err)
			}
			c.testCommitBoundary = nil
			requireHandoffMode(t, c, 0, false)
			var receipts int
			if err := c.db.QueryRow("SELECT count(*) FROM requests WHERE principal=? AND id=?", "managed-preparation-control:"+c.instance, r.RequestID).Scan(&receipts); err != nil {
				t.Fatal(err)
			}
			if committed {
				requireHandoffIntent(t, c, 1, true)
				if receipts != 1 {
					t.Fatal("committed mode lost receipt")
				}
			} else {
				requireHandoffIntent(t, c, 0, false)
				if receipts != 0 {
					t.Fatal("rollback retained receipt")
				}
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			c = ingressOpen(t, cfg)
			requireHandoffMode(t, c, 0, committed)
			if _, err := c.ControlManagedPreparation(context.Background(), r); !errors.Is(err, ErrManagedPreparationConflict) {
				t.Fatal("old-generation recovery replay changed mode", err)
			}
		})
	}
}

func TestManagedHandoffLostOpenAckCannotTurnOldCloseIntoHandoffProof(t *testing.T) {
	c, cfg := ingressFixture(t)
	closeRequest := handoffRequest(c, "original-close", true)
	if _, err := c.ControlManagedPreparation(context.Background(), closeRequest); err != nil {
		t.Fatal(err)
	}
	openRequest := handoffRequest(c, "open-lost-ack", false)
	fault := errors.New("synthetic lost open commit ack")
	c.testCommitBoundary = func(op string, committed bool) error {
		if op == "managed-preparation-control" && committed {
			return fault
		}
		return nil
	}
	if _, err := c.ControlManagedPreparation(context.Background(), openRequest); !errors.Is(err, fault) {
		t.Fatal(err)
	}
	c.testCommitBoundary = nil
	// Raw status is current-process mode, not proof of the latest durable intent.
	requireHandoffMode(t, c, 1, true)
	requireHandoffIntent(t, c, 2, false)
	if _, err := c.ControlManagedPreparation(context.Background(), closeRequest); !errors.Is(err, ErrManagedPreparationConflict) {
		t.Fatal("superseded close receipt falsely proved handoff", err)
	}
	freshClose := handoffRequest(c, "fresh-close-after-unknown-open", true)
	if _, err := c.ControlManagedPreparation(context.Background(), freshClose); err != nil {
		t.Fatal("fresh explicit close could not resolve pending intent", err)
	}
	requireHandoffMode(t, c, 2, true)
	requireHandoffIntent(t, c, 3, true)
	if _, err := c.ControlManagedPreparation(context.Background(), openRequest); !errors.Is(err, ErrManagedPreparationConflict) {
		t.Fatal("old open replay rewrote newer close", err)
	}
	if _, err := c.ControlManagedPreparation(context.Background(), freshClose); err != nil {
		t.Fatal(err)
	}
	requireHandoffIntent(t, c, 3, true)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = ingressOpen(t, cfg)
	requireHandoffMode(t, c, 0, true)
}

func TestManagedHandoffLatestLostOpenAckReplayAppliesIntentOnce(t *testing.T) {
	c, cfg := ingressFixture(t)
	if _, err := c.ControlManagedPreparation(context.Background(), handoffRequest(c, "initial-close", true)); err != nil {
		t.Fatal(err)
	}
	r := handoffRequest(c, "latest-open-lost-ack", false)
	fault := errors.New("synthetic lost latest open ack")
	c.testCommitBoundary = func(op string, committed bool) error {
		if op == "managed-preparation-control" && committed {
			return fault
		}
		return nil
	}
	if _, err := c.ControlManagedPreparation(context.Background(), r); !errors.Is(err, fault) {
		t.Fatal(err)
	}
	c.testCommitBoundary = nil
	requireHandoffMode(t, c, 1, true)
	requireHandoffIntent(t, c, 2, false)
	for i := 0; i < 2; i++ {
		if _, err := c.ControlManagedPreparation(context.Background(), r); err != nil {
			t.Fatal("latest exact open replay failed", err)
		}
		requireHandoffMode(t, c, 2, false)
		requireHandoffIntent(t, c, 2, false)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = ingressOpen(t, cfg)
	requireHandoffMode(t, c, 0, false)
}

func TestManagedHandoffRefusesMalformedReservedIntentAtOpen(t *testing.T) {
	for _, mode := range []string{"zero", "negative", "fraction", "text", "action", "cutoff", "wrong-target", "extra-target"} {
		t.Run(mode, func(t *testing.T) {
			c, cfg := ingressFixture(t)
			var revision any = int64(1)
			target, action, cutoff := "controller", "closed", ""
			switch mode {
			case "zero":
				revision = 0
			case "negative":
				revision = -1
			case "fraction":
				revision = 1.5
			case "text":
				revision = "invalid"
			case "action":
				action = "drain"
			case "cutoff":
				cutoff = "2099-01-01T00:00:00Z"
			case "wrong-target":
				target = "worker"
			}
			if _, err := c.db.Exec("INSERT INTO target_controls VALUES('managed_preparation',?,?,?,?)", target, revision, action, cutoff); err != nil {
				t.Fatal(err)
			}
			if mode == "extra-target" {
				if _, err := c.db.Exec("INSERT INTO target_controls VALUES('managed_preparation','other',2,'open','')"); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			opened, err := Open(cfg)
			if opened != nil {
				opened.Close()
			}
			if err == nil || !strings.Contains(err.Error(), "managed preparation") {
				t.Fatal("malformed reserved intent did not fail closed", err)
			}
		})
	}
}

func TestManagedHandoffDurableRevisionCannotOverflow(t *testing.T) {
	c, cfg := ingressFixture(t)
	if _, err := c.db.Exec("INSERT INTO target_controls VALUES('managed_preparation','controller',?,'closed','')", int64(math.MaxInt64)); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c = ingressOpen(t, cfg)
	requireHandoffMode(t, c, 0, true)
	if _, err := c.ControlManagedPreparation(context.Background(), handoffRequest(c, "cannot-overflow", false)); !errors.Is(err, ErrManagedPreparationConflict) {
		t.Fatal(err)
	}
	requireHandoffIntent(t, c, math.MaxInt64, true)
}
