package controller

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// StandingKaggleCPUDueOwner selects metadata only. AdvanceKaggleCPUSession still
// performs the original fenced claim; a racing worker may simply find no claim.
// Stale-instance claims remain visible so the existing recovery path can settle
// their local I/O ownership without declaring a remote execution stopped.
func (c *Controller) StandingKaggleCPUDueOwner(ctx context.Context, serviceID string) (string, error) {
	return c.standingCPUDueOwner(ctx, serviceID, 0)
}

// class 0 preserves the public due-order selector; +1 selects observations,
// -1 the other original managed work. Selection is still metadata only.
func (c *Controller) standingCPUDueOwner(ctx context.Context, serviceID string, class int) (string, error) {
	if serviceID == "" || len(serviceID) > 256 {
		return "", ErrManagedInvalid
	}
	index, filter := "managed_standing_due", ""
	if class > 0 {
		index, filter = "managed_standing_observe_due", " AND phase='running'"
	} else if class < 0 {
		filter = " AND phase!='running'"
	}
	var id string
	err := c.db.QueryRowContext(ctx, `SELECT id FROM managed_sessions INDEXED BY `+index+`
 WHERE standing_service=? AND provider_kind=? AND phase!='closed'`+filter+`
 AND (phase!='unresolved' OR (`+redundantCPURecoverySQL+`))
 AND (active_instance='' OR active_instance!=?) AND next_due<=?
 ORDER BY next_due,id LIMIT 1`, serviceID, fixedCPUPlannedKind, c.instance, time.Now().UnixMilli()).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrManagedUnavailable
	}
	return id, err
}

// AdvanceStandingKaggleCPUSession advances at most one due owner belonging to
// this standing approval. It never claims an unrelated owner as a filter.
func (c *Controller) AdvanceStandingKaggleCPUSession(ctx context.Context, serviceID string, setup ManagedCPUSetup) (ManagedSession, error) {
	return c.advanceStandingCPU(ctx, serviceID, setup, nil)
}

func (c *Controller) fairStandingCPUOwner(ctx context.Context, serviceID string, observe bool) (string, error) {
	class := -1
	if observe {
		class = 1
	}
	id, err := c.standingCPUDueOwner(ctx, serviceID, class)
	if err != ErrManagedUnavailable {
		return id, err
	}
	return c.standingCPUDueOwner(ctx, serviceID, -class)
}

func (c *Controller) advanceStandingCPU(ctx context.Context, serviceID string, setup ManagedCPUSetup, preferObserve *bool) (ManagedSession, error) {
	lifetime, finish, err := c.beginArtifactTransfer(ctx)
	if err != nil {
		return ManagedSession{}, err
	}
	defer finish()
	// One extra metadata-only selection can recover a lost selected claim.
	// No due work or any admitted work/error still ends this scheduled turn.
	for attempt := 0; attempt < 2; attempt++ {
		if err := lifetime.Err(); err != nil {
			return ManagedSession{}, err
		}
		var id string
		var err error
		if preferObserve == nil {
			id, err = c.StandingKaggleCPUDueOwner(lifetime, serviceID)
		} else {
			id, err = c.fairStandingCPUOwner(lifetime, serviceID, *preferObserve)
		}
		if err != nil {
			return ManagedSession{}, err
		}
		noClaim := false
		owner, err := c.advanceKaggleCPUOwnerWithClaimOutcome(lifetime, id, setup, c.CollectManagedOutputs, &noClaim)
		if preferObserve != nil && owner.ID != "" {
			// Alternate only after admitted work. Empty/lost claims do not burn
			// a class opportunity, and fallback never leaves eligible work idle.
			*preferObserve = !*preferObserve
		}
		if !noClaim || owner.ID != "" || err != ErrManagedUnavailable {
			return owner, err
		}
	}
	return ManagedSession{}, ErrManagedUnavailable
}

// RunStandingKaggleCPUSessions runs one bounded advancer worker. The command
// starts only the fixed approved transfer width of these workers, not one
// goroutine for every historical or collection-pending owner.
func (c *Controller) RunStandingKaggleCPUSessions(ctx context.Context, serviceID string, setup ManagedCPUSetup, interval time.Duration) error {
	if setup == nil || serviceID == "" || len(serviceID) > 256 || interval <= 0 {
		return ErrManagedInvalid
	}
	lifetime, finish, err := c.beginArtifactTransfer(ctx)
	if err != nil {
		return err
	}
	defer finish()
	preferObserve := true
	return c.runCPUServiceSteps(lifetime, interval, func(step context.Context) (ManagedSession, error) {
		return c.advanceStandingCPU(step, serviceID, setup, &preferObserve)
	})
}

// ManagedCPUServiceWidth reuses the existing approved transfer-admission width;
// it is not another quota or a lifetime limit on standing-session issuance.
func (c *Controller) ManagedCPUServiceWidth(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	// The entry/main joins this short startup metadata snapshot before Close.
	// Cancellation must not auto-rollback between BeginTx and policy's queries.
	tx, err := c.db.BeginTx(context.WithoutCancel(ctx), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	policy, err := c.policy(tx)
	if err != nil {
		return 0, err
	}
	return policy.TransferSlots, nil
}
