package controller

import (
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/controller/kaggle"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func cpuServiceWait(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if condition() {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("CPU service fixture did not progress")
		case <-tick.C:
		}
	}
}
func TestCPUServiceDisabledAndInterval(t *testing.T) {
	var absent *Controller
	if e := absent.RunKaggleCPUSessions(context.Background(), "", nil, 0); e != nil {
		t.Fatal(e)
	}
	setup := func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		t.Fatal("unexpected setup")
		return kaggle.CPUHTTPConfig{}, nil
	}
	if e := absent.RunKaggleCPUSessions(context.Background(), "owner", setup, 0); !errors.Is(e, ErrManagedInvalid) {
		t.Fatal(e)
	}
}
func TestCPUServiceMissingOrWrongKindOwnerFailsBeforeSetup(t *testing.T) {
	f := cmNew(t)
	calls := 0
	setup := func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		calls++
		return kaggle.CPUHTTPConfig{}, nil
	}
	if e := f.f.c.RunKaggleCPUSessions(context.Background(), "missing-owner", setup, time.Millisecond); e == nil {
		t.Fatal("missing selected owner admitted")
	}
	tx, e := f.f.c.db.Begin()
	if e != nil {
		t.Fatal(e)
	}
	owner, e := managedLoad(tx, f.owner.ID)
	if e != nil {
		t.Fatal(e)
	}
	owner.ProviderKind = kaggle.FakeNativeDarwin
	if e = managedSave(tx, owner); e != nil {
		t.Fatal(e)
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
	if e = f.f.c.RunKaggleCPUSessions(context.Background(), f.owner.ID, setup, time.Millisecond); !errors.Is(e, ErrManagedInvalid) || calls != 0 {
		t.Fatal("wrong family reached setup", calls, e)
	}
}
func TestCPUServiceCancelledSelectedAdmissionStillFinishesMetadataOnly(t *testing.T) {
	f := cmNew(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	setup := func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		calls++
		return kaggle.CPUHTTPConfig{}, errors.New("cancelled step reached setup")
	}
	owner, e := f.f.c.advanceKaggleCPUOwner(ctx, f.owner.ID, setup, f.f.c.CollectManagedOutputs)
	if !errors.Is(e, context.Canceled) || !managedCPUCommittedPending(e) || owner.ActiveInstance != "" || !owner.SlotHeld || calls != 0 {
		t.Fatal("cancelled admission lost metadata finalization", owner, e)
	}
	if _, e = f.f.c.db.Exec("UPDATE managed_sessions SET next_due=? WHERE id=?", time.Now().Add(time.Hour).UnixMilli(), f.owner.ID); e != nil {
		t.Fatal(e)
	}
	if _, e = f.f.c.advanceKaggleCPUOwner(ctx, f.owner.ID, setup, f.f.c.CollectManagedOutputs); e != ErrManagedUnavailable || calls != 0 {
		t.Fatal("cancelled idle admission raced SQL rollback", e)
	}
	if _, e = f.f.c.AdvanceKaggleCPUSession(ctx, setup, f.f.c.CollectManagedOutputs); !errors.Is(e, context.Canceled) {
		t.Fatal("wildcard library cancellation changed", e)
	}
}
func TestCPUServiceIdleCloseJoinsWithoutTransferSlot(t *testing.T) {
	fixture := cmNew(t)
	f := fixture.f
	if _, e := f.c.db.Exec("UPDATE managed_sessions SET next_due=? WHERE id=?", time.Now().Add(time.Hour).UnixMilli(), fixture.owner.ID); e != nil {
		t.Fatal(e)
	}
	started := make(chan struct{})
	signalled := &cpuServiceStartedContext{Context: context.Background(), started: started}
	done := make(chan error, 1)
	setup := func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		t.Error("idle service requested setup")
		return kaggle.CPUHTTPConfig{}, nil
	}
	go func() { done <- f.c.RunKaggleCPUSessions(signalled, fixture.owner.ID, setup, time.Hour) }()
	<-started
	if count := ingressCount(t, f.c, "ingress_transfers"); count != 0 {
		t.Fatal("idle runner held a provider/ingress transfer slot", count)
	}
	if e := f.c.Close(); e != nil {
		t.Fatal(e)
	}
	if e := <-done; e != context.Canceled {
		t.Fatal(e)
	}
}

type cpuServiceStartedContext struct {
	context.Context
	once    sync.Once
	started chan struct{}
}

func (c *cpuServiceStartedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.started) })
	return c.Context.Done()
}
func TestCPUServiceCommittedExpectedFailureDoesNotTouchOtherOwner(t *testing.T) {
	for _, stale := range []bool{false, true} {
		t.Run(map[bool]string{false: "due-unconfigured", true: "stale-unconfigured"}[stale], func(t *testing.T) {
			f := cmNew(t)
			fcSubmit(t, f.f.c, "unconfigured-service-owner", nil)
			request := f.f.request
			request.RequestID = "other-service-request"
			request.BundleID = "other-service-bundle"
			blocked, e := f.f.c.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 2, WorkersPerSession: 1}, request)
			if e != nil {
				t.Fatal(e)
			}
			if _, e = f.f.c.db.Exec("UPDATE managed_sessions SET next_due=? WHERE id=?", time.Unix(0, 1).UnixMilli(), blocked.ID); e != nil {
				t.Fatal(e)
			}
			if stale {
				tx, e := f.f.c.db.Begin()
				if e != nil {
					t.Fatal(e)
				}
				other, e := managedLoad(tx, blocked.ID)
				if e != nil {
					t.Fatal(e)
				}
				other.ActiveInstance = "prior-controller-instance"
				if e = managedSave(tx, other); e != nil {
					t.Fatal(e)
				}
				if e = tx.Commit(); e != nil {
					t.Fatal(e)
				}
			}
			before, e := f.f.c.ManagedSession(context.Background(), blocked.ID)
			if e != nil {
				t.Fatal(e)
			}
			var deferred atomic.Int64
			setup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				if owner.ID != f.owner.ID {
					t.Error("claimed unconfigured owner")
					return kaggle.CPUHTTPConfig{}, errors.New("unexpected owner")
				}
				if deferred.Add(1) == 1 {
					return kaggle.CPUHTTPConfig{}, errors.Join(ErrManagedUnavailable, &kaggle.CPUHTTPError{Status: 429})
				}
				return f.setup(ctx, owner, plan, pinned)
			}
			f.correlate.Store(1)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- f.f.c.RunKaggleCPUSessions(ctx, f.owner.ID, setup, 5*time.Millisecond) }()
			cpuServiceWait(t, func() bool {
				owner, e := f.f.c.ManagedSession(context.Background(), f.owner.ID)
				return e == nil && owner.Execution != nil
			})
			cancel()
			if e = <-done; e != context.Canceled {
				t.Fatal(e)
			}
			saved, e := f.f.c.ManagedSession(context.Background(), blocked.ID)
			if e != nil || deferred.Load() == 0 || string(encoded(saved)) != string(encoded(before)) || f.saves.Load() != 1 {
				t.Fatal("ordinary deferred owner blocked unrelated work", saved, e)
			}
		})
	}
}
func TestCPUServiceMalformedRemote429RemainsPendingAndResolvesExactVersion(t *testing.T) {
	f := cmNew(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- f.f.c.RunKaggleCPUSessions(ctx, f.owner.ID, f.setup, 5*time.Millisecond) }()
	cpuServiceWait(t, func() bool {
		owner, e := f.f.c.ManagedSession(context.Background(), f.owner.ID)
		return e == nil && owner.Phase == ManagedSubmitting && owner.CandidateExecution != nil && owner.LastError != ""
	})
	select {
	case e := <-done:
		t.Fatal("remote429 body decode stopped service", e)
	default:
	}
	f.correlate.Store(1)
	cpuServiceWait(t, func() bool {
		owner, e := f.f.c.ManagedSession(context.Background(), f.owner.ID)
		return e == nil && owner.Execution != nil
	})
	cancel()
	if e := <-done; e != context.Canceled {
		t.Fatal(e)
	}
	owner, e := f.f.c.ManagedSession(context.Background(), f.owner.ID)
	if e != nil || owner.Execution.Version != 7 || owner.PreparedSource == nil || !owner.SlotHeld || f.saves.Load() != 1 {
		t.Fatal("remote429 caused repush or lost original binding", owner, e)
	}
}
func TestCPUServiceRemoteRetryAfterIsDurableWithoutEarlyProviderIO(t *testing.T) {
	f := cmNew(t)
	setup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		cfg, e := f.setup(ctx, owner, plan, pinned)
		client := *cfg.Client
		base := client.Transport
		client.Transport = cmRoundTripper(func(r *http.Request) (*http.Response, error) {
			response, err := base.RoundTrip(r)
			if response != nil && response.StatusCode == 429 {
				response.Header.Set("Retry-After", "60")
			}
			return response, err
		})
		cfg.Client = &client
		return cfg, e
	}
	started := time.Now()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- f.f.c.RunKaggleCPUSessions(ctx, f.owner.ID, setup, time.Millisecond) }()
	cpuServiceWait(t, func() bool {
		owner, e := f.f.c.ManagedSession(context.Background(), f.owner.ID)
		return e == nil && owner.Phase == ManagedSubmitting && owner.CandidateExecution != nil && owner.LastError != ""
	})
	cancel()
	if e := <-done; e != context.Canceled {
		t.Fatal(e)
	}
	owner, e := f.f.c.ManagedSession(context.Background(), f.owner.ID)
	if e != nil || owner.NextDue.Before(started.Add(60*time.Second)) || owner.CandidateExecution.Version != 7 || owner.Execution != nil || !owner.SlotHeld {
		t.Fatal("remote delay not committed with exact ambiguity", owner, e)
	}
	saves, gets := f.saves.Load(), f.gets.Load()
	if _, e = f.f.c.advanceKaggleCPUOwner(context.Background(), f.owner.ID, setup, f.f.c.CollectManagedOutputs); e != ErrManagedUnavailable {
		t.Fatal("owner became due before remote delay", e)
	}
	if f.saves.Load() != saves || f.gets.Load() != gets || saves != 1 || gets != 1 {
		t.Fatal("early retry/repush ignored durable due", saves, gets)
	}
	envelope, e := f.f.c.FiniteBundle(context.Background(), f.owner.BundleID)
	if e != nil || envelope.BundleDigest != f.env.BundleDigest {
		t.Fatal("retry delay renewed original authority", e)
	}
}
func TestCPUServiceLocalJSONFailureIsNotRemotePending(t *testing.T) {
	f := cmNew(t)
	var value any
	decodeError := json.Unmarshal([]byte("{"), &value)
	setup := func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		return kaggle.CPUHTTPConfig{}, decodeError
	}
	e := f.f.c.RunKaggleCPUSessions(context.Background(), f.owner.ID, setup, time.Millisecond)
	if !errors.Is(e, decodeError) || managedCPUCommittedPending(e) {
		t.Fatal("localJSONerror was treated as remote data", e)
	}
}
func TestCPUServiceUnexpectedJoinedErrorRemainsLoud(t *testing.T) {
	f := cmNew(t)
	unexpected := errors.New("unexpected metadata failure")
	cause := errors.Join(&kaggle.CPUHTTPError{Status: 429}, unexpected)
	setup := func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		return kaggle.CPUHTTPConfig{}, cause
	}
	e := f.f.c.RunKaggleCPUSessions(context.Background(), f.owner.ID, setup, time.Millisecond)
	if !errors.Is(e, unexpected) || managedCPUCommittedPending(e) {
		t.Fatal("joined fatal hidden by expected branch", e)
	}
}
func TestCPUServiceFinishCommitFailureNeverBecomesPending(t *testing.T) {
	f := cmNew(t)
	claimed, _, e := f.f.c.managedClaimKind(context.Background(), fixedCPUPlannedKind)
	if e != nil {
		t.Fatal(e)
	}
	// A deferred FK violation makes UPDATE/managedSave succeed, but COMMIT fail.
	_, e = f.f.c.db.Exec(`CREATE TABLE cpu_service_commit_failure(owner TEXT REFERENCES managed_sessions(id) DEFERRABLE INITIALLY DEFERRED); CREATE TRIGGER cpu_service_fail_finish AFTER UPDATE ON managed_sessions BEGIN INSERT INTO cpu_service_commit_failure VALUES('missing-owner'); END;`)
	if e != nil {
		t.Fatal(e)
	}
	returned, e := f.f.c.managedFinish(context.Background(), claimed, nil, errors.Join(context.Canceled, &kaggle.CPUHTTPError{Status: 429}))
	if e == nil || returned.ID == "" || managedCPUCommittedPending(e) {
		t.Fatal("nonempty returned owner hid failed commit", returned, e)
	}
	// The deliberately failed deferred-constraint COMMIT leaves SQLite's
	// transaction open even though database/sql has marked its Tx done. Clean
	// up that injected fault before inspecting durable state; production exits
	// loudly on this failure and never retries the operation on this connection.
	if _, rollbackErr := f.f.c.db.Exec("ROLLBACK"); rollbackErr != nil {
		t.Fatal(rollbackErr)
	}
	saved, loadErr := f.f.c.ManagedSession(context.Background(), claimed.ID)
	if loadErr != nil || saved.ActiveInstance == "" {
		t.Fatal("failed commit falsely cleared operation", saved, loadErr)
	}
}
func TestCPUServiceCloseJoinsProviderReturnBeforeRootRelease(t *testing.T) {
	f := cmNew(t)
	if _, e := cmAdvance(t, f.f.c, f, f.setup, nil); e != nil {
		t.Fatal(e)
	}
	msDue(t, f.f.c, f.owner.ID)
	entered, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	f.blockCorrelation = func(context.Context) { close(entered); <-release }
	setup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		cfg, e := f.setup(ctx, owner, plan, pinned)
		client := *cfg.Client
		base := client.Transport
		client.Transport = cmRoundTripper(func(r *http.Request) (*http.Response, error) {
			response, err := base.RoundTrip(r)
			if r.Context().Err() != nil {
				close(cancelled)
				<-release
			}
			return response, err
		})
		cfg.Client = &client
		return cfg, e
	}
	done := make(chan error, 1)
	go func() { done <- f.f.c.RunKaggleCPUSessions(context.Background(), f.owner.ID, setup, time.Millisecond) }()
	<-entered
	closed := make(chan error, 1)
	go func() { closed <- f.f.c.Close() }()
	<-cancelled
	select {
	case e := <-closed:
		t.Fatal("Close released live local IO", e)
	default:
	}
	if other, e := Open(f.f.cfg); e == nil {
		other.Close()
		t.Fatal("second authority opened")
	}
	unblock()
	if e := <-done; e != context.Canceled {
		t.Fatal(e)
	}
	if e := <-closed; e != nil {
		t.Fatal(e)
	}
	c, e := Open(f.f.cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	saved, e := c.ManagedSession(context.Background(), f.owner.ID)
	if e != nil || saved.CandidateExecution == nil || saved.CandidateExecution.Version != 7 || saved.PreparedSource == nil || saved.Execution != nil || !saved.SlotHeld {
		t.Fatal("service lost durable ambiguity", saved, e)
	}
}
