package controller

import (
	"context"
	"testing"
	"time"

	"hermes/internal/controller/kaggle"
)

// Metadata-only fixtures: setup stops before any provider/file IO. The due
// classes deliberately remain eligible to model sustained collection backlog.
func TestStandingCPUFairServiceOpportunities(t *testing.T) {
	f, service, ids := standingDispatchCollisionFixture(t)
	ctx := context.Background()
	running := ids[len(ids)-1]
	for _, id := range ids {
		tx, err := f.c.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		owner, err := managedLoad(tx, id)
		if err == nil {
			owner.Phase = ManagedCollecting
			owner.NextDue = time.Unix(0, 0).Add(-time.Hour)
			if id == running {
				owner.Phase = ManagedRunning
				owner.NextDue = time.Unix(0, 0)
			}
			err = managedSave(tx, owner)
		}
		if err == nil {
			err = tx.Commit()
		}
		tx.Rollback()
		if err != nil {
			t.Fatal(err)
		}
	}
	legacy, err := f.c.StandingKaggleCPUDueOwner(ctx, service)
	if err != nil || legacy == running {
		t.Fatal("fixture did not put older collectors ahead of observation", legacy, err)
	}
	preferred := true
	observations := 0
	collected := map[string]bool{}
	setup := func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		return kaggle.CPUHTTPConfig{}, ErrManagedUnavailable
	}
	for turn := 0; turn < 6; turn++ {
		owner, err := f.c.advanceStandingCPU(ctx, service, setup, &preferred)
		if !managedCPUCommittedPending(err) || owner.ID == "" || owner.ActiveInstance != "" {
			t.Fatal("fair service lost original fenced admitted work", owner.ID, err)
		}
		if (turn%2 == 0) != (owner.ID == running) {
			t.Fatal("one continuously due class starved the other", turn, owner.ID)
		}
		if owner.ID == running {
			observations++
			msDue(t, f.c, running)
		} else {
			collected[owner.ID] = true
		}
	}
	if observations != 3 || len(collected) != 3 {
		t.Fatal("observation/collection opportunities did not both progress", observations, collected)
	}
}

func TestStandingCPUFairFallbackDoesNotWasteAvailableWork(t *testing.T) {
	f, service, ids := standingDispatchCollisionFixture(t)
	ctx := context.Background()
	// All owners are sealed: an observation-preferred turn must fall back.
	id, err := f.c.fairStandingCPUOwner(ctx, service, true)
	if err != nil || id != ids[0] {
		t.Fatal("empty observation class left other due work idle", id, err)
	}
	preferred := true
	owner, err := f.c.advanceStandingCPU(ctx, service, func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		return kaggle.CPUHTTPConfig{}, ErrManagedUnavailable
	}, &preferred)
	if owner.ID != ids[0] || !managedCPUCommittedPending(err) || preferred {
		t.Fatal("admitted fallback did not alternate its next opportunity", owner.ID, err)
	}
	// A different empty service must not consume a preferred opportunity.
	preferred = true
	owner, err = f.c.advanceStandingCPU(ctx, "no-such-service", nil, &preferred)
	if owner.ID != "" || err != ErrManagedUnavailable || !preferred {
		t.Fatal("an empty claim consumed an observation opportunity", owner.ID, err)
	}
}
