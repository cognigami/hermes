package controller

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/platform"
	"modernc.org/sqlite"
)

// This fixture exercises only the SQL checkpoint/ACK boundary. It starts no
// controller service, HTTP listener, validator, application or provider. Records
// are synthetic preexisting metadata, not a qualification of result acceptance.
func collectionCheckpointFixture(t *testing.T) (*Controller, ManagedSession, contracts.FiniteImportAck) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "state #%+ 雪")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	dsn, err := controllerMetadataDSN(root)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err = db.ExecContext(ctx, schema+finiteSchema+managedSchema+"CREATE TEMP TABLE checkpoint_connection_marker(value INTEGER);"); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(root, "metadata.sqlite")); err != nil {
		t.Fatal("production DSN did not select the exact escaped fixture filename", err)
	}
	c := &Controller{db: db, instance: "checkpoint-fixture", cfg: Config{Root: root}}
	if err = c.initFixedCPUSchema(); err != nil {
		t.Fatal(err)
	}
	owner := ManagedSession{
		ID: "checkpoint-owner", BundleID: "checkpoint-bundle", BundleDigest: contracts.Hash([]byte("bundle")),
		ProviderKind: fixedCPUPlannedKind, Phase: ManagedCollecting, Cursor: "original-cursor",
		ExecutionTerminal: true, ActiveInstance: c.instance, OperationRevision: 7,
		NextDue: time.Now().UTC(), SlotHeld: true,
	}
	member := contracts.Hash([]byte("member"))
	candidate := contracts.Hash([]byte("prior-raw-candidate"))
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{"INSERT INTO runs VALUES(?)", []any{"checkpoint-run"}},
		{"INSERT INTO definitions VALUES(?,?,?)", []any{"checkpoint-unit", member, []byte("{}")}},
		{"INSERT INTO run_units VALUES(?,?,1)", []any{"checkpoint-run", "checkpoint-unit"}},
		{"INSERT INTO assignments(id,run_id,worker,session,manifest) VALUES(?,?,?,?,?)", []any{"checkpoint-assignment", "checkpoint-run", "synthetic-worker", "synthetic-session", []byte("{}")}},
		{"INSERT INTO candidates(digest,run_id,unit_id,assignment_id,manifest,output_digest,state,attempts) VALUES(?,?,?,?,?,?,'pending',0)", []any{candidate, "checkpoint-run", "checkpoint-unit", "checkpoint-assignment", []byte("{}"), candidate}},
		{"INSERT INTO finite_exports(revision,bundle_id,worker_id,session_id,admission_key,digest,manifest) VALUES(1,?,?,?,?,?,?)", []any{owner.BundleID, "synthetic-worker", "synthetic-session", "synthetic-admission", owner.BundleDigest, []byte("{}")}},
		{"INSERT INTO finite_members VALUES(?,1,?)", []any{"checkpoint-assignment", member}},
		{"INSERT INTO finite_member_ack(assignment_id,reconciliation_revision) VALUES(?,3)", []any{"checkpoint-assignment"}},
		{"INSERT INTO finite_raw_ack VALUES(?,?)", []any{"checkpoint-assignment", candidate}},
	} {
		if _, err = tx.ExecContext(ctx, statement.sql, statement.args...); err != nil {
			t.Fatal(err)
		}
	}
	if err = managedInsert(tx, owner); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	ack, err := c.FiniteAcknowledgment(ctx, owner.BundleDigest)
	if err != nil {
		t.Fatal(err)
	}
	if len(ack.Members) != 1 || len(ack.Members[0].RawPublished) != 1 || ack.Members[0].ReconciliationRevision != 3 {
		t.Fatal("fixture lacks its prior durable ACK", ack)
	}
	collectionCheckpointConnectionState(t, c, true)
	return c, owner, ack
}

// Inspect one physical connection, including real BEGIN/ROLLBACK, rather than
// comparing settings read from potentially different leases. The TEMP marker
// was created outside the operation transaction and disappears on replacement.
func collectionCheckpointConnectionState(t *testing.T, c *Controller, markerPresent bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	connection, err := c.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	var foreignKeys, synchronous, busy, marker int
	var mode string
	for _, query := range []struct {
		sql string
		dst any
	}{
		{"PRAGMA foreign_keys", &foreignKeys},
		{"PRAGMA synchronous", &synchronous},
		{"PRAGMA journal_mode", &mode},
		{"PRAGMA busy_timeout", &busy},
		{"SELECT count(*) FROM sqlite_temp_master WHERE name='checkpoint_connection_marker'", &marker},
	} {
		if err = connection.QueryRowContext(ctx, query.sql).Scan(query.dst); err != nil {
			t.Fatal(err)
		}
	}
	if foreignKeys != 1 || synchronous != 2 || mode != "wal" || busy != 5000 || (marker == 1) != markerPresent {
		t.Fatal("connection identity or normal-controller SQLite policy changed", foreignKeys, synchronous, mode, busy, marker, markerPresent)
	}
	tx, err := connection.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal("connection retained an ended sql.Tx's physical SQLite transaction", err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err = connection.Close(); err != nil {
		t.Fatal(err)
	}
}

func collectionCheckpointState(t *testing.T, c *Controller, original ManagedSession, ack contracts.FiniteImportAck) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	current, err := c.ManagedSession(ctx, original.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(current, original) {
		t.Fatal("checkpoint durable owner/cursor/claim/completion differs", current, original)
	}
	currentAck, err := c.FiniteAcknowledgment(ctx, original.BundleDigest)
	if err != nil || !reflect.DeepEqual(currentAck, ack) {
		t.Fatal("checkpoint changed prior durable ACK", currentAck, ack, err)
	}
	if c.db.Stats().InUse != 0 {
		t.Fatal("checkpoint retained the metadata connection")
	}
}

func TestManagedCollectionCheckpointCancellation(t *testing.T) {
	t.Run("production-dsn-path-and-policy", func(t *testing.T) {
		c, _, _ := collectionCheckpointFixture(t)
		dsn, err := controllerMetadataDSN(c.cfg.Root)
		if err != nil {
			t.Fatal(err)
		}
		uri, err := url.Parse(dsn)
		if err != nil || uri.Scheme != "file" || uri.Host != "" || uri.Path != filepath.Join(c.cfg.Root, "metadata.sqlite") {
			t.Fatal("normal-controller metadata filename changed through URI encoding", dsn, err)
		}
		query := uri.Query()
		if len(query) != 1 || !reflect.DeepEqual(query["_pragma"], []string{"journal_mode(WAL)", "synchronous(FULL)", "foreign_keys(1)", "busy_timeout(5000)"}) {
			t.Fatal("DSN added or changed normal-controller SQLite settings", query)
		}
		if _, err = controllerMetadataDSN("relative-root"); err == nil {
			t.Fatal("DSN helper accepted an ambiguous relative file URI")
		}
		// Encoding-only coverage does NOT qualify migration from the old raw
		// '?' DSN spelling. Do not open either its old or escaped filename.
		helperRoot := c.cfg.Root + "?helper-only"
		helperDSN, err := controllerMetadataDSN(helperRoot)
		if err != nil {
			t.Fatal(err)
		}
		helperURI, err := url.Parse(helperDSN)
		if err != nil || helperURI.Path != filepath.Join(helperRoot, "metadata.sqlite") || !reflect.DeepEqual(helperURI.Query(), query) {
			t.Fatal("helper failed to encode a literal question mark", helperDSN, err)
		}
	})
	t.Run("deadline-after-begin", func(t *testing.T) {
		c, owner, ack := collectionCheckpointFixture(t)
		// Match the collector's existing independent one-second metadata budget.
		parent := context.Background()
		ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), time.Second)
		defer cancel()
		began, owned := false, false
		c.testManagedCollectionTx = func(tx *sql.Tx) {
			began = true
			<-ctx.Done()
			// The entered transaction must still own the sole connection after
			// the operation deadline, until this method explicitly rolls back.
			probe, stop := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer stop()
			var n int
			if err := c.db.QueryRowContext(probe, "SELECT 1").Scan(&n); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("entered transaction lost its connection ownership", err)
			}
			// This synthetic probe uses the transaction itself to distinguish
			// an active transaction from merely retaining a connection handle.
			if err := tx.QueryRow("SELECT 1").Scan(&n); err != nil || n != 1 {
				t.Fatal("entered transaction ended asynchronously", n, err)
			}
			owned = true
		}
		_, err := c.SaveManagedCollectionProgress(ctx, owner.ID, owner.OperationRevision, ManagedCollectionProgress{Cursor: "next-cursor", Complete: true})
		c.testManagedCollectionTx = nil
		t.Logf("began=%t transaction_owned_after_deadline=%t parent_live=%t error_tx_done=%t error_deadline=%t checkpoint_error=%v", began, owned, parent.Err() == nil, errors.Is(err, sql.ErrTxDone), errors.Is(err, context.DeadlineExceeded), err)
		collectionCheckpointState(t, c, owner, ack)
		if !began || !owned || parent.Err() != nil || c.db.Stats().InUse != 0 {
			t.Fatal("checkpoint transaction ownership or explicit release was not proved")
		}
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, sql.ErrTxDone) {
			t.Fatal("entered checkpoint lost its actual deadline to transaction-done failure", err)
		}
	})
	t.Run("deadline-waiting-for-connection", func(t *testing.T) {
		c, owner, ack := collectionCheckpointFixture(t)
		acquire, cancelAcquire := context.WithTimeout(context.Background(), time.Second)
		connection, err := c.db.Conn(acquire)
		cancelAcquire()
		if err != nil {
			t.Fatal(err)
		}
		defer connection.Close()
		began := false
		c.testManagedCollectionTx = func(*sql.Tx) { began = true }
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, err = c.SaveManagedCollectionProgress(ctx, owner.ID, owner.OperationRevision, ManagedCollectionProgress{Cursor: "next-cursor", Complete: true})
		c.testManagedCollectionTx = nil
		if closeErr := connection.Close(); closeErr != nil {
			t.Fatal(closeErr)
		}
		collectionCheckpointState(t, c, owner, ack)
		if began || !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, sql.ErrTxDone) {
			t.Fatal("connection-wait deadline entered transaction or changed error identity", began, err)
		}
	})
	for _, mode := range []string{"caller-cancel-before-commit", "independent-precommit-failure", "mixed-precommit-failure"} {
		t.Run(mode, func(t *testing.T) {
			c, owner, ack := collectionCheckpointFixture(t)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			independent := errors.New("independent checkpoint boundary failure")
			var injected error
			before, after := 0, 0
			c.testCommitBoundary = func(operation string, committed bool) error {
				if operation != "managed-collection-checkpoint" {
					t.Fatal("unexpected commit boundary", operation)
				}
				if committed {
					after++
					return nil
				}
				before++
				if mode != "independent-precommit-failure" {
					cancel()
				}
				if mode == "independent-precommit-failure" {
					injected = independent
				} else if mode == "mixed-precommit-failure" {
					injected = errors.Join(ctx.Err(), independent)
				}
				return injected
			}
			_, err := c.SaveManagedCollectionProgress(ctx, owner.ID, owner.OperationRevision, ManagedCollectionProgress{Cursor: "next-cursor", Complete: true})
			c.testCommitBoundary = nil
			collectionCheckpointState(t, c, owner, ack)
			if before != 1 || after != 0 || errors.Is(err, sql.ErrTxDone) {
				t.Fatal("failed checkpoint committed, repeated or lost its error", before, after, err)
			}
			if mode == "caller-cancel-before-commit" {
				if !platform.IsPureCancellation(err) || !errors.Is(err, context.Canceled) {
					t.Fatal("caller cancellation was lost", err)
				}
			} else if err != injected || !errors.Is(err, independent) || platform.IsPureCancellation(err) {
				t.Fatal("independent precommit error was changed or hidden", err)
			}
			if mode == "mixed-precommit-failure" && !errors.Is(err, context.Canceled) {
				t.Fatal("independent error hid cancellation", err)
			}
		})
	}
	for _, mode := range []string{"healthy-commit", "cancel-after-commit", "independent-postcommit-failure"} {
		t.Run(mode, func(t *testing.T) {
			c, owner, ack := collectionCheckpointFixture(t)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			independent := errors.New("independent failure after committed checkpoint")
			before, after := 0, 0
			c.testCommitBoundary = func(operation string, committed bool) error {
				if operation != "managed-collection-checkpoint" {
					t.Fatal("unexpected commit boundary", operation)
				}
				if !committed {
					before++
					return nil
				}
				after++
				if mode == "cancel-after-commit" {
					cancel()
				}
				if mode == "independent-postcommit-failure" {
					return independent
				}
				return nil
			}
			progress := ManagedCollectionProgress{Cursor: "next-cursor", Complete: true}
			current, err := c.SaveManagedCollectionProgress(ctx, owner.ID, owner.OperationRevision, progress)
			c.testCommitBoundary = nil
			if before != 1 || after != 1 {
				t.Fatal("healthy checkpoint was not committed exactly once", before, after)
			}
			if mode == "independent-postcommit-failure" {
				if err != independent {
					t.Fatal("postcommit error was changed or hidden", err)
				}
			} else if err != nil {
				t.Fatal("durable commit was falsely reported as failed cancellation or rollback", err)
			}
			if mode == "cancel-after-commit" && ctx.Err() != context.Canceled {
				t.Fatal("control did not observe cancellation after the real commit")
			}
			expected := owner
			expected.Cursor, expected.CollectionComplete, expected.NextDue = progress.Cursor, true, current.NextDue
			if !current.NextDue.After(owner.NextDue) || !reflect.DeepEqual(current, expected) {
				t.Fatal("committed checkpoint changed original owner/claim/accounting", current, expected)
			}
			collectionCheckpointState(t, c, expected, ack)
		})
	}
	t.Run("independent-update-failure", func(t *testing.T) {
		c, owner, ack := collectionCheckpointFixture(t)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, err := c.db.ExecContext(ctx, `CREATE TRIGGER checkpoint_update_failure BEFORE UPDATE ON managed_sessions BEGIN SELECT RAISE(ABORT,'synthetic checkpoint update failure'); END`); err != nil {
			t.Fatal(err)
		}
		_, err := c.SaveManagedCollectionProgress(ctx, owner.ID, owner.OperationRevision, ManagedCollectionProgress{Cursor: "next-cursor", Complete: true})
		var failure *sqlite.Error
		if !errors.As(err, &failure) || ctx.Err() != nil || platform.IsPureCancellation(err) {
			t.Fatal("real independent SQL update failure was hidden or relabeled", err)
		}
		collectionCheckpointState(t, c, owner, ack)
	})
	t.Run("real-driver-commit-failure-discards-connection", func(t *testing.T) {
		c, owner, ack := collectionCheckpointFixture(t)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, err := c.db.ExecContext(ctx, `
CREATE TABLE checkpoint_commit_parent(id INTEGER PRIMARY KEY);
CREATE TABLE checkpoint_commit_child(parent_id INTEGER REFERENCES checkpoint_commit_parent(id) DEFERRABLE INITIALLY DEFERRED);
CREATE TRIGGER checkpoint_commit_failure AFTER UPDATE ON managed_sessions BEGIN INSERT INTO checkpoint_commit_child VALUES(1); END;
`); err != nil {
			t.Fatal(err)
		}
		before, after := 0, 0
		c.testCommitBoundary = func(operation string, committed bool) error {
			if operation != "managed-collection-checkpoint" {
				t.Fatal("unexpected commit boundary", operation)
			}
			if committed {
				after++
			} else {
				before++
			}
			return nil
		}
		progress := ManagedCollectionProgress{Cursor: "next-cursor", Complete: true}
		_, err := c.SaveManagedCollectionProgress(ctx, owner.ID, owner.OperationRevision, progress)
		var failure *sqlite.Error
		// SQLite's extended SQLITE_CONSTRAINT_FOREIGNKEY code is 787. The
		// deferred constraint fails inside the REAL driver Commit, not UPDATE.
		if !errors.As(err, &failure) || failure.Code() != 787 || before != 1 || after != 0 || errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) || errors.Is(err, sql.ErrTxDone) {
			t.Fatal("driver commit error was hidden, retried or polluted by disposal", before, after, err)
		}
		collectionCheckpointConnectionState(t, c, false)
		collectionCheckpointState(t, c, owner, ack)
		var pending int
		if err = c.db.QueryRowContext(ctx, "SELECT count(*) FROM checkpoint_commit_child").Scan(&pending); err != nil || pending != 0 {
			t.Fatal("failed synthetic commit left durable partial rows", pending, err)
		}
		// This is a separate, deliberate fixture call after removing only the
		// synthetic failure trigger, NOT an automatic retry of a failed commit.
		if _, err = c.db.ExecContext(ctx, "DROP TRIGGER checkpoint_commit_failure"); err != nil {
			t.Fatal(err)
		}
		current, err := c.SaveManagedCollectionProgress(ctx, owner.ID, owner.OperationRevision, progress)
		c.testCommitBoundary = nil
		if err != nil || before != 2 || after != 1 {
			t.Fatal("replacement did not support one separately requested healthy checkpoint", before, after, err)
		}
		expected := owner
		expected.Cursor, expected.CollectionComplete, expected.NextDue = progress.Cursor, true, current.NextDue
		if !reflect.DeepEqual(current, expected) {
			t.Fatal("replacement changed original owner/claim/accounting", current, expected)
		}
		collectionCheckpointState(t, c, expected, ack)
	})
	t.Run("caller-cancel-with-independent-rollback-failure", func(t *testing.T) {
		c, owner, ack := collectionCheckpointFixture(t)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		c.testManagedCollectionTx = func(tx *sql.Tx) {
			// End only the synthetic DRIVER transaction, without marking the
			// sql.Tx done. Its later real Rollback must fail independently.
			if _, err := tx.ExecContext(ctx, "ROLLBACK"); err != nil {
				t.Fatal(err)
			}
			cancel()
		}
		_, err := c.SaveManagedCollectionProgress(ctx, owner.ID, owner.OperationRevision, ManagedCollectionProgress{Cursor: "next-cursor", Complete: true})
		c.testManagedCollectionTx = nil
		var failure *sqlite.Error
		if !errors.Is(err, context.Canceled) || !errors.As(err, &failure) || platform.IsPureCancellation(err) || managedCPUExpectedCause(err) || errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) {
			t.Fatal("explicit rollback failure or caller cancellation was hidden or polluted by disposal", err)
		}
		// This proves discard on a real rollback error, not a real rollback-I/O
		// failure while an underlying transaction is still active.
		collectionCheckpointConnectionState(t, c, false)
		collectionCheckpointState(t, c, owner, ack)
	})
	for _, failure := range []struct {
		name string
		err  error
	}{
		{"independent-transaction-done", sql.ErrTxDone},
		{"independent-driver-bad-connection", driver.ErrBadConn},
	} {
		t.Run(failure.name, func(t *testing.T) {
			c, owner, ack := collectionCheckpointFixture(t)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			c.testCommitBoundary = func(operation string, committed bool) error {
				if operation != "managed-collection-checkpoint" || committed {
					t.Fatal("unexpected commit after independent failure", operation, committed)
				}
				return failure.err
			}
			_, err := c.SaveManagedCollectionProgress(ctx, owner.ID, owner.OperationRevision, ManagedCollectionProgress{Cursor: "next-cursor", Complete: true})
			c.testCommitBoundary = nil
			if err != failure.err || ctx.Err() != nil || managedCPUExpectedCause(err) {
				t.Fatal("independent transaction error was normalized or made retryable", err, ctx.Err())
			}
			// An injected boundary error is NOT proof that an actual driver
			// Commit/Rollback invalidated this connection. Its rollback succeeded.
			collectionCheckpointConnectionState(t, c, true)
			collectionCheckpointState(t, c, owner, ack)
		})
	}
	for _, mode := range []string{"foreign-instance", "stale-revision"} {
		t.Run(mode, func(t *testing.T) {
			c, owner, ack := collectionCheckpointFixture(t)
			revision := owner.OperationRevision
			if mode == "foreign-instance" {
				c.instance = "other-instance"
			} else {
				revision++
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, err := c.SaveManagedCollectionProgress(ctx, owner.ID, revision, ManagedCollectionProgress{Cursor: "next-cursor", Complete: true})
			if !errors.Is(err, ErrManagedInvalid) {
				t.Fatal("checkpoint lost its original claim fence", err)
			}
			collectionCheckpointState(t, c, owner, ack)
		})
	}
}
