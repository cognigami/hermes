package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"math"
	"sync"

	"hermes/internal/contracts"
)

var ErrManagedPreparationConflict = errors.New("managed preparation generation/revision or drain fence conflict")

func (c *Controller) managedPreparationStatusLocked() contracts.ManagedPreparationStatus {
	return contracts.ManagedPreparationStatus{SchemaVersion: 1, Generation: c.instance, Revision: c.managedRevision, Closed: c.managedClosed, ActiveOperations: c.managedActive, Drained: c.managedClosed && c.managedActive == 0, Scope: "all_managed_advancement_and_fresh_cpu_seals"}
}
func (c *Controller) ManagedPreparationStatus(ctx context.Context) (contracts.ManagedPreparationStatus, error) {
	c.managedMu.Lock()
	defer c.managedMu.Unlock()
	if err := ctx.Err(); err != nil {
		return contracts.ManagedPreparationStatus{}, err
	}
	return c.managedPreparationStatusLocked(), nil
}

// This reserved singleton is admission intent only, never a native run/worker
// control. Its durable revision is independent of the process-local wire fence.
type managedPreparationIntent struct {
	revision int64
	closed   bool
}

type managedPreparationReceipt struct {
	Status         contracts.ManagedPreparationStatus `json:"status"`
	IntentRevision int64                              `json:"intent_revision"`
}

func readManagedPreparationIntent(tx *sql.Tx) (managedPreparationIntent, error) {
	var intent managedPreparationIntent
	rows, err := tx.Query("SELECT target,revision,action,terminate_at FROM target_controls WHERE kind='managed_preparation' LIMIT 2")
	if err != nil {
		return intent, err
	}
	defer rows.Close()
	if !rows.Next() {
		return intent, rows.Err()
	}
	var target, revision, action, terminate any
	if err = rows.Scan(&target, &revision, &action, &terminate); err != nil {
		return intent, err
	}
	t, targetOK := target.(string)
	r, revisionOK := revision.(int64)
	a, actionOK := action.(string)
	cutoff, cutoffOK := terminate.(string)
	if !targetOK || t != "controller" || !revisionOK || r <= 0 || !actionOK || (a != "closed" && a != "open") || !cutoffOK || cutoff != "" || rows.Next() {
		return intent, errors.New("invalid managed preparation admission intent")
	}
	if err = rows.Err(); err != nil {
		return intent, err
	}
	return managedPreparationIntent{revision: r, closed: a == "closed"}, nil
}

func (c *Controller) ControlManagedPreparation(ctx context.Context, r contracts.ManagedPreparationControl) (contracts.ManagedPreparationStatus, error) {
	var empty contracts.ManagedPreparationStatus
	if err := r.Validate(); err != nil {
		return empty, err
	}
	lifetime, finish, err := c.beginArtifactTransfer(ctx)
	if err != nil {
		return empty, err
	}
	defer finish()
	digest := contracts.Hash(encoded(r))
	c.managedMu.Lock()
	defer c.managedMu.Unlock()
	if err = lifetime.Err(); err != nil {
		return empty, err
	}
	if r.Generation != c.instance {
		return empty, ErrManagedPreparationConflict
	}
	// Desired mode and its request receipt commit atomically in the existing
	// stores. Old process-local-only receipts are not durable admission intent.
	tx, err := c.db.BeginTx(lifetime, nil)
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	var prior string
	var outcome []byte
	principal := "managed-preparation-control:" + c.instance
	err = tx.QueryRow("SELECT body_digest,outcome FROM requests WHERE principal=? AND id=?", principal, r.RequestID).Scan(&prior, &outcome)
	exists := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return empty, err
	}
	intent, err := readManagedPreparationIntent(tx)
	if err != nil {
		return empty, err
	}
	if exists {
		var receipt managedPreparationReceipt
		if prior != digest || contracts.Decode(bytes.NewReader(outcome), &receipt) != nil || receipt.Status.Validate() != nil || receipt.Status.Generation != r.Generation || receipt.Status.Revision != r.ExpectedRevision+1 || receipt.Status.Closed != *r.Closed || receipt.IntentRevision <= 0 || receipt.IntentRevision != intent.revision || receipt.Status.Closed != intent.closed {
			return empty, ErrManagedPreparationConflict
		}
		if c.managedRevision == receipt.Status.Revision && c.managedClosed == receipt.Status.Closed {
			return c.managedPreparationStatusLocked(), nil
		}
	}
	if r.ExpectedRevision != c.managedRevision || c.managedRevision == math.MaxInt64 {
		return empty, ErrManagedPreparationConflict
	}
	if !exists {
		if intent.revision == math.MaxInt64 {
			return empty, ErrManagedPreparationConflict
		}
		receipt := managedPreparationReceipt{Status: c.managedPreparationStatusLocked(), IntentRevision: intent.revision + 1}
		receipt.Status.Revision++
		receipt.Status.Closed = *r.Closed
		receipt.Status.Drained = receipt.Status.Closed && receipt.Status.ActiveOperations == 0
		action := "open"
		if *r.Closed {
			action = "closed"
		}
		if _, err = tx.Exec("INSERT INTO target_controls(kind,target,revision,action,terminate_at) VALUES('managed_preparation','controller',?,?,'') ON CONFLICT(kind,target) DO UPDATE SET revision=excluded.revision,action=excluded.action,terminate_at=excluded.terminate_at", receipt.IntentRevision, action); err != nil {
			return empty, err
		}
		if _, err = tx.Exec("INSERT INTO requests VALUES(?,?,?,?)", principal, r.RequestID, digest, encoded(receipt)); err != nil {
			return empty, err
		}
		if err = c.commit(tx, "managed-preparation-control"); err != nil {
			return empty, err
		}
	}
	// A failed/lost commit acknowledgment cannot silently change mode. Exact
	// same-generation replay may apply its already committed intent once, but
	// cannot undo any later control revision. Return live counts, not old drain.
	c.managedClosed = *r.Closed
	c.managedRevision++
	return c.managedPreparationStatusLocked(), nil
}

// This admission covers ONE actual advancement, including setup, nested IO,
// checkpoints, managedFinish and deferred releases—not the idle service loop.
// Closing admission never cancels an already owned operation or lower ingress.
func (c *Controller) beginManagedAction(ctx context.Context, kind, wanted string) (func(), error) {
	c.managedMu.Lock()
	// Preserve the selected CPU service's existing cancellation-independent,
	// metadata-only claim/finalization. Its plan/provider IO still sees ctx's
	// cancellation; wildcard callers retain their early cancellation refusal.
	if err := ctx.Err(); err != nil && !(kind == fixedCPUPlannedKind && wanted != "") {
		c.managedMu.Unlock()
		return nil, err
	}
	if c.managedClosed {
		err := c.recoverManagedClaimOnly(ctx, kind, wanted)
		c.managedMu.Unlock()
		if err != nil {
			return nil, err
		}
		return nil, ErrManagedUnavailable
	}
	c.managedActive++
	c.managedMu.Unlock()
	var once sync.Once
	return func() { once.Do(func() { c.managedMu.Lock(); c.managedActive--; c.managedMu.Unlock() }) }, nil
}
