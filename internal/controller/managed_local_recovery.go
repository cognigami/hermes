package controller

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// Only prior-instance Go IO ownership is recovered. External effect uncertainty,
// phase, checkpoint, source and all original execution rights remain unchanged.
func (c *Controller) recoverOldManagedClaim(tx *sql.Tx, kind, wanted string) error {
	filter := ""
	args := []any{kind}
	if wanted != "" {
		filter = " AND id=?"
		args = append(args, wanted)
	}
	var id string
	err := tx.QueryRow("SELECT id FROM managed_sessions WHERE provider_kind=?"+filter+" AND active_instance!='' AND active_instance!=? LIMIT 1", append(args, c.instance)...).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	owner, err := managedLoad(tx, id)
	if err != nil {
		return err
	}
	owner.ActiveInstance = ""
	owner.NextDue = time.Now().UTC()
	return managedSave(tx, owner)
}

// Closed admission may commit this metadata-only part, never the combined claim
// path. The admission mutex is held by the caller through this commit.
func (c *Controller) recoverManagedClaimOnly(ctx context.Context, kind, wanted string) error {
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = c.recoverOldManagedClaim(tx, kind, wanted); err != nil {
		return err
	}
	return tx.Commit()
}
