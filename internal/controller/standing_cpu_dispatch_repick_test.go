package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"hermes/internal/controller/kaggle"
)

func TestStandingCPUDispatchRepicksLostSelectedClaim(t *testing.T) {
	f, service, ids := standingDispatchCollisionFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	// Force the real entry to finish its due peek before A is claimed. The
	// sole SQL connection and existing admission mutex supply both barriers;
	// no production hook or favorable goroutine schedule is needed.
	lease, err := f.c.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { lease.Close() }()
	f.c.managedMu.Lock()
	locked := true
	defer func() {
		if locked {
			f.c.managedMu.Unlock()
		}
	}()
	before := f.c.db.Stats().WaitCount
	type result struct {
		owner ManagedSession
		err   error
	}
	done := make(chan result, 1)
	calls := 0
	setup := func(_ context.Context, owner ManagedSession, _ kaggle.StagePlan, _ *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		calls++
		// Stop before provider construction/IO, after the real scoped claim.
		return kaggle.CPUHTTPConfig{}, ErrManagedUnavailable
	}
	go func() {
		owner, err := f.c.AdvanceStandingKaggleCPUSession(ctx, service, setup)
		done <- result{owner, err}
	}()
	joined := false
	defer func() {
		cancel()
		if locked {
			f.c.managedMu.Unlock()
			locked = false
		}
		lease.Close()
		if !joined {
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("synthetic advancer did not join")
			}
		}
	}()
	// No other goroutine uses SQL in this fixture: the blocked first query is
	// precisely StandingKaggleCPUDueOwner, not provider or validator work.
	cpuServiceWait(t, func() bool { return f.c.db.Stats().WaitCount > before })
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	nextLease, err := f.c.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	lease = nextLease
	// Reacquisition completes only after the queued peek releases SQL. The
	// advancer cannot claim while managedMu is still held here.
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	claim, _, err := f.c.claimManagedOwner(ctx, fixedCPUPlannedKind, ids[0])
	if err != nil {
		t.Fatal(err)
	}
	finishStandingDispatchCollisionClaim(t, f.c, claim)
	f.c.managedMu.Unlock()
	locked = false
	var got result
	select {
	case got = <-done:
		joined = true
	case <-ctx.Done():
		t.Fatal("real standing entry did not finish", ctx.Err())
	}
	if got.owner.ID != ids[1] || calls != 1 || !managedCPUCommittedPending(got.err) {
		t.Fatal("lost A consumed the turn instead of claiming B once", got.owner.ID, calls, got.err)
	}
	for _, id := range ids[2:] {
		owner, err := f.c.ManagedSession(context.Background(), id)
		if err != nil || owner.ActiveInstance != "" || owner.OperationRevision != 0 || owner.Phase != ManagedSealed {
			t.Fatal("repick touched an unrelated due owner", id, owner, err)
		}
	}
	if active, err := f.c.ManagedPreparationStatus(context.Background()); err != nil || active.ActiveOperations != 0 {
		t.Fatal("repick leaked an admitted scope", active, err)
	}
}

func TestStandingCPUDispatchRepickExclusions(t *testing.T) {
	for _, mode := range []string{"no-due", "closed", "nil-setup", "canceled", "setup-unavailable", "setup-capacity", "setup-unexpected"} {
		t.Run(mode, func(t *testing.T) {
			f, service, ids := standingDispatchCollisionFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			calls := 0
			cause := error(ErrManagedUnavailable)
			if mode == "setup-capacity" {
				cause = ErrControllerCapacity
			} else if mode == "setup-unexpected" {
				cause = errors.New("synthetic independent setup failure")
			}
			var setup ManagedCPUSetup = func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				calls++
				return kaggle.CPUHTTPConfig{}, cause
			}
			switch mode {
			case "no-due":
				tx, err := f.c.db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				for _, id := range ids {
					owner, err := managedLoad(tx, id)
					if err != nil {
						t.Fatal(err)
					}
					owner.NextDue = time.Now().Add(time.Minute)
					if err := managedSave(tx, owner); err != nil {
						t.Fatal(err)
					}
				}
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
			case "closed":
				setManagedGate(t, f.c, true)
			case "nil-setup":
				setup = nil
			case "canceled":
				cancel()
			}
			owner, err := f.c.AdvanceStandingKaggleCPUSession(ctx, service, setup)
			work := mode == "setup-unavailable" || mode == "setup-capacity" || mode == "setup-unexpected"
			if work {
				if owner.ID != ids[0] || calls != 1 || !errors.Is(err, cause) {
					t.Fatal("post-claim failure switched owners or repeated work", owner.ID, calls, err)
				}
			} else {
				expected := err == ErrManagedUnavailable
				if mode == "canceled" {
					expected = errors.Is(err, context.Canceled)
				} else if mode == "nil-setup" {
					// Existing nil setup is a contextual wrapper, not the raw
					// noRows sentinel used to identify selected claim losses.
					_, legacy := f.c.advanceKaggleCPUOwner(ctx, ids[0], nil, nil)
					expected = errors.Is(err, ErrManagedUnavailable) && err != ErrManagedUnavailable && legacy != nil && err.Error() == legacy.Error()
				}
				if owner.ID != "" || calls != 0 || !expected {
					t.Fatal("no-work refusal retried or changed its error", owner.ID, calls, err)
				}
			}
			for _, id := range ids[1:] {
				other, err := f.c.ManagedSession(context.Background(), id)
				if err != nil || other.OperationRevision != 0 || other.ActiveInstance != "" {
					t.Fatal("refusal or completed work repicked another owner", id, other, err)
				}
			}
		})
	}
}

func TestStandingCPUDispatchRepickPreservesDirectClaimSemantics(t *testing.T) {
	f, _, ids := standingDispatchCollisionFixture(t)
	ctx := context.Background()
	claim, _, err := f.c.managedClaimOwner(ctx, fixedCPUPlannedKind, ids[0])
	if err != nil {
		t.Fatal(err)
	}
	finishStandingDispatchCollisionClaim(t, f.c, claim)
	calls := 0
	setup := func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		calls++
		return kaggle.CPUHTTPConfig{}, errors.New("unexpected setup")
	}
	owner, err := f.c.advanceKaggleCPUOwner(ctx, ids[0], setup, nil)
	if err != ErrManagedUnavailable || owner.ID != "" || calls != 0 {
		t.Fatal("legacy direct advance lost its exact sentinel", owner, calls, err)
	}
	var noClaim bool
	owner, err = f.c.advanceKaggleCPUOwnerWithClaimOutcome(ctx, ids[0], setup, nil, &noClaim)
	if err != ErrManagedUnavailable || owner.ID != "" || !noClaim || calls != 0 {
		t.Fatal("opt-in selected no-claim provenance was not exact", owner, noClaim, calls, err)
	}
	setManagedGate(t, f.c, true)
	noClaim = true
	owner, err = f.c.advanceKaggleCPUOwnerWithClaimOutcome(ctx, ids[0], setup, nil, &noClaim)
	if err != ErrManagedUnavailable || owner.ID != "" || noClaim || calls != 0 {
		t.Fatal("closed admission was confused with a lost claim", owner, noClaim, calls, err)
	}
	setManagedGate(t, f.c, false)
	noClaim = true
	_, legacyNilSetup := f.c.advanceKaggleCPUOwner(ctx, ids[0], nil, nil)
	owner, err = f.c.advanceKaggleCPUOwnerWithClaimOutcome(ctx, ids[0], nil, nil, &noClaim)
	if !errors.Is(err, ErrManagedUnavailable) || err == ErrManagedUnavailable || legacyNilSetup == nil || err.Error() != legacyNilSetup.Error() || owner.ID != "" || noClaim || calls != 0 {
		t.Fatal("nil setup changed its wrapper or was confused with a lost claim", owner, noClaim, calls, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	noClaim = true
	owner, err = f.c.advanceKaggleCPUOwnerWithClaimOutcome(canceled, ids[0], setup, nil, &noClaim)
	if err != ErrManagedUnavailable || owner.ID != "" || noClaim || calls != 0 {
		t.Fatal("canceled selected metadata rejection became retryable", owner, noClaim, calls, err)
	}
}

func TestStandingCPUDispatchRepickDoesNotRetryCollectorFailure(t *testing.T) {
	f, _, ids := standingDispatchCollisionFixture(t)
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	owner, err := managedLoad(tx, ids[0])
	if err != nil {
		t.Fatal(err)
	}
	owner.Phase = ManagedCollecting
	owner.Execution = &kaggle.Ref{Owner: "synthetic", Slug: "not-contacted", Version: 1, Private: true}
	if err := managedSave(tx, owner); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	calls := 0
	var noClaim bool
	owner, err = f.c.advanceManagedOwnerWithClaimOutcome(context.Background(), fixedCPUPlannedKind, ids[0], func(context.Context, ManagedSession, kaggle.StagePlan) (kaggle.Provider, error) {
		return &gateStageProvider{}, nil // Kind only; no provider method is called.
	}, func(context.Context, ManagedSession, kaggle.Provider) (ManagedCollectionProgress, error) {
		calls++
		return ManagedCollectionProgress{}, ErrManagedUnavailable
	}, &noClaim)
	if owner.ID != ids[0] || noClaim || calls != 1 || !managedCPUCommittedPending(err) {
		t.Fatal("collector error became a selected claim loss", owner.ID, noClaim, calls, err)
	}
}
