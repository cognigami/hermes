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
	// Reuse the normal request journal for nonce/body identity, not durable
	// admission mode. A replacement generation always uses its startup flag.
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
	if exists {
		var receipt contracts.ManagedPreparationStatus
		if prior != digest || contracts.Decode(bytes.NewReader(outcome), &receipt) != nil || receipt.Validate() != nil || receipt.Generation != r.Generation || receipt.Revision != r.ExpectedRevision+1 || receipt.Closed != *r.Closed {
			return empty, ErrManagedPreparationConflict
		}
		if c.managedRevision == receipt.Revision && c.managedClosed == receipt.Closed {
			return c.managedPreparationStatusLocked(), nil
		}
	}
	if r.ExpectedRevision != c.managedRevision || c.managedRevision == math.MaxInt64 {
		return empty, ErrManagedPreparationConflict
	}
	if !exists {
		receipt := c.managedPreparationStatusLocked()
		receipt.Revision++
		receipt.Closed = *r.Closed
		receipt.Drained = receipt.Closed && receipt.ActiveOperations == 0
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
