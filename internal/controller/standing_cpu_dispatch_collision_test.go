package controller

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"testing"
	"time"
)

// These fixtures exercise metadata selection/claims only. They neither prepare
// a provider nor run an application, validator, network server or subprocess.
func standingDispatchCollisionFixture(t *testing.T) (*fcFixture, string, []string) {
	t.Helper()
	previous := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	f := fcNew(t)
	fcSubmit(t, f.c, "dispatch-collision-first", nil)
	fcSubmit(t, f.c, "dispatch-collision-second", nil)
	request := standingCPURequest()
	// Explicit synthetic bounds only; no production lifetime is changed.
	request.StopAfterMillis = 5000
	request.TerminateAfterMillis = 6000
	request.HandoffAfterMillis = 7000
	cfg := ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}
	ids := make([]string, 0, 4)
	for ordinal := int64(1); ordinal <= 4; ordinal++ {
		request.Ordinal = ordinal
		owner, err := f.c.IssueStandingKaggleCPU(context.Background(), cfg, request)
		if err != nil {
			t.Fatal(err)
		}
		msDue(t, f.c, owner.ID)
		ids = append(ids, owner.ID)
	}
	// msDue gives all four the same due time; the existing selector breaks
	// this tie by ID. A is therefore ids[0], not necessarily ordinal one.
	sort.Strings(ids)
	return f, request.ServiceID, ids
}

func finishStandingDispatchCollisionClaim(t *testing.T, c *Controller, claim ManagedSession) {
	t.Helper()
	t.Cleanup(func() {
		if _, err := c.managedFinish(context.Background(), claim, nil, nil); err != nil {
			t.Error("finish synthetic claimed owner:", err)
		}
	})
}

func TestStandingCPUDispatchCollisionClaimsOnlySelectedOwner(t *testing.T) {
	f, service, ids := standingDispatchCollisionFixture(t)
	ctx := context.Background()
	var selected [4]string
	// Force one legal concurrent interleaving deterministically: every due
	// read finishes before any fenced claim starts. No timing race is needed.
	for i := range selected {
		id, err := f.c.StandingKaggleCPUDueOwner(ctx, service)
		if err != nil || id != ids[0] {
			t.Fatal("due reads did not select the same oldest A", id, err)
		}
		selected[i] = id
	}
	winners, unavailable := 0, 0
	for _, id := range selected {
		owner, action, err := f.c.managedClaimOwner(ctx, fixedCPUPlannedKind, id)
		if err == nil {
			winners++
			finishStandingDispatchCollisionClaim(t, f.c, owner)
			if owner.ID != ids[0] || owner.ActiveInstance != f.c.instance || owner.OperationRevision != 1 || action == "" {
				t.Fatal("claim did not fence the selected original owner", owner, action)
			}
			continue
		}
		if err != ErrManagedUnavailable || owner.ID != "" || action != "" {
			t.Fatal("losing selected claim changed owner or error", owner, action, err)
		}
		unavailable++
	}
	if winners != 1 || unavailable != 3 {
		t.Fatal("selected-owner collision did not leave one winner", winners, unavailable)
	}
	for _, id := range ids[1:] {
		owner, err := f.c.ManagedSession(ctx, id)
		if err != nil || owner.Phase != ManagedSealed || owner.ActiveInstance != "" || owner.OperationRevision != 0 || !owner.NextDue.Equal(time.Unix(0, 0)) {
			t.Fatal("collision claimed or deferred another due owner", id, owner, err)
		}
	}
	if id, err := f.c.StandingKaggleCPUDueOwner(ctx, service); err != nil || id != ids[1] {
		t.Fatal("B did not remain eligible behind claimed A", id, err)
	}
	// This proves a possible wasted selection turn, not a measured collision
	// rate or the cause/share of any live service's observed delay.
}

func TestStandingCPUDispatchCollisionWaitsForNextTick(t *testing.T) {
	f, service, ids := standingDispatchCollisionFixture(t)
	claim, _, err := f.c.managedClaimOwner(context.Background(), fixedCPUPlannedKind, ids[0])
	if err != nil {
		t.Fatal(err)
	}
	finishStandingDispatchCollisionClaim(t, f.c, claim)
	lost, action, collision := f.c.managedClaimOwner(context.Background(), fixedCPUPlannedKind, ids[0])
	if collision != ErrManagedUnavailable || lost.ID != "" || action != "" {
		t.Fatal("fixture did not produce a losing selected claim", lost, action, collision)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	waiting := make(chan struct{})
	// This existing context fixture marks evaluation of the service's wait
	// select. Feed the already obtained claim result to the first callback so
	// metadata reads cannot accidentally supply that marker themselves.
	lifetime := &cpuServiceStartedContext{Context: ctx, started: waiting}
	attempts := 0
	const interval = 25 * time.Millisecond
	err = f.c.runCPUServiceSteps(lifetime, interval, func(step context.Context) (ManagedSession, error) {
		attempts++
		if attempts == 1 {
			return lost, collision
		}
		if attempts != 2 {
			return ManagedSession{}, errors.New("unexpected additional service attempt")
		}
		select {
		case <-waiting:
		default:
			return ManagedSession{}, errors.New("losing claim immediately repicked without the service wait")
		}
		if err := step.Err(); err != nil {
			return ManagedSession{}, fmt.Errorf("fixture expired before the next ticker turn: %w", err)
		}
		id, err := f.c.StandingKaggleCPUDueOwner(step, service)
		if err != nil || id != ids[1] {
			return ManagedSession{}, fmt.Errorf("next turn did not find available B: id=%q err=%v", id, err)
		}
		cancel()
		return ManagedSession{}, ErrManagedUnavailable
	})
	if err != context.Canceled || attempts != 2 {
		t.Fatal("service did not defer the available work to its ticker turn", attempts, err)
	}
	// The persistent ticker may already have a buffered tick after a slow
	// operation. This asserts the wait boundary, not a full interval of sleep
	// after every operation or any live throughput/latency estimate.
}
