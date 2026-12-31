package controller

import (
	"context"
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"io"
	"testing"
	"time"
)

type msProvider struct {
	kind                                                string
	stageCalls, submitCalls, resolveCalls, observeCalls int
	intent                                              kaggle.SubmissionIntent
	submit                                              func(context.Context, kaggle.SubmissionIntent) (kaggle.SubmissionResult, error)
	resolve                                             func(context.Context, kaggle.SubmissionIntent) (kaggle.SubmissionResult, error)
	observe                                             func(context.Context, kaggle.Ref) (kaggle.Observation, error)
}

func (p *msProvider) Kind() string {
	if p.kind != "" {
		return p.kind
	}
	return kaggle.FakeNativeDarwin
}
func (p *msProvider) Stage(_ context.Context, plan kaggle.StagePlan) (kaggle.StageResult, error) {
	p.stageCalls++
	return kaggle.StageResult{Key: plan.Key, BundleDigest: plan.Bundle.BundleDigest, Input: &kaggle.Ref{Owner: "fake", Slug: plan.Key, Version: 1, Private: true}, Ready: true}, nil
}
func msFound(i kaggle.SubmissionIntent) kaggle.SubmissionResult {
	return kaggle.SubmissionResult{Key: i.Key, BundleDigest: i.Stage.Bundle.BundleDigest, Disposition: kaggle.Found, Execution: &kaggle.Ref{Owner: "fake", Slug: i.Key, Version: 1, Private: true}}
}
func (p *msProvider) Submit(ctx context.Context, intent kaggle.SubmissionIntent) (kaggle.SubmissionResult, error) {
	p.submitCalls++
	p.intent = intent
	if p.submit != nil {
		return p.submit(ctx, intent)
	}
	return msFound(intent), nil
}
func (p *msProvider) ResolveSubmission(ctx context.Context, intent kaggle.SubmissionIntent) (kaggle.SubmissionResult, error) {
	p.resolveCalls++
	p.intent = intent
	if p.resolve != nil {
		return p.resolve(ctx, intent)
	}
	return msFound(intent), nil
}
func (p *msProvider) Observe(ctx context.Context, ref kaggle.Ref) (kaggle.Observation, error) {
	p.observeCalls++
	if p.observe != nil {
		return p.observe(ctx, ref)
	}
	return kaggle.Observation{Execution: ref, SubmissionKey: p.intent.Key, BundleDigest: p.intent.Stage.Bundle.BundleDigest}, nil
}
func (p *msProvider) ListOutputs(context.Context, kaggle.Ref, string) (kaggle.OutputPage, error) {
	return kaggle.OutputPage{}, errors.New("collector not part of session-state fixture")
}
func (p *msProvider) OpenOutput(context.Context, kaggle.Ref, string) (io.ReadCloser, error) {
	return nil, errors.New("unexpected output IO")
}
func msCreate(t *testing.T, f *finiteFixture) ManagedSession {
	t.Helper()
	owner, e := f.c.CreateManagedSession(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, f.request)
	if e != nil {
		t.Fatal(e)
	}
	return owner
}
func msDue(t *testing.T, c *Controller, id string) {
	t.Helper()
	tx, e := c.db.Begin()
	if e != nil {
		t.Fatal(e)
	}
	defer tx.Rollback()
	owner, e := managedLoad(tx, id)
	if e != nil {
		t.Fatal(e)
	}
	owner.NextDue = time.Unix(0, 0).UTC()
	if e = managedSave(tx, owner); e != nil {
		t.Fatal(e)
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
}
func msAdvance(t *testing.T, c *Controller, owner ManagedSession, p kaggle.Provider, collect ManagedCollectionFunc) ManagedSession {
	t.Helper()
	msDue(t, c, owner.ID)
	next, e := c.AdvanceManagedSession(context.Background(), p, collect)
	if e != nil {
		t.Fatal(e)
	}
	return next
}

func ScenarioManagedOwnerAtomicSessionCapacitySeparateProcessCap(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	owner := msCreate(t, f)
	if owner.WorkersPerSession != 1 || !owner.SlotHeld {
		t.Fatal(owner)
	}
	bundle, e := f.c.FiniteBundle(context.Background(), owner.BundleID)
	if e != nil || len(bundle.Bundle.Members) != 2 {
		t.Fatal("process cap became session/member cap", e)
	}
	retry, e := f.c.CreateManagedSession(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, f.request)
	if e != nil || retry.ID != owner.ID || retry.BundleDigest != owner.BundleDigest {
		t.Fatal("owner retry changed authority", e)
	}
	request := f.request
	request.RequestID = "next-owner"
	request.BundleID = "next-bundle"
	if _, e = f.c.CreateManagedSession(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, request); !errors.Is(e, ErrManagedUnavailable) {
		t.Fatal("session capacity ignored", e)
	}
	if ingressCount(t, f.c, "managed_sessions") != 1 || ingressCount(t, f.c, "assignments") != 2 || ingressCount(t, f.c, "finite_exports") != 1 {
		t.Fatal("owner cap failure left another seal")
	}
	if _, e = f.c.AdvanceManagedSession(context.Background(), &msProvider{kind: "real-kaggle-linux"}, nil); !errors.Is(e, ErrManagedInvalid) {
		t.Fatal("real/cold backend admitted", e)
	}
}
func ScenarioManagedAtomicOwnerRollsBackWhenNativeSealBlocked(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	reservationControl(t, f.c, "worker", "local", "drain", 0)
	if _, e := f.c.CreateManagedSession(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, f.request); e == nil {
		t.Fatal("paused native host sealed")
	}
	for _, table := range []string{"managed_sessions", "finite_exports", "assignments", "allocation_reservations"} {
		if ingressCount(t, f.c, table) != 0 {
			t.Fatal("partial owner transaction", table)
		}
	}
}
func ScenarioManagedSubmissionAmbiguityRestartResolvesExactOriginal(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	owner := msCreate(t, f)
	provider := &msProvider{submit: func(context.Context, kaggle.SubmissionIntent) (kaggle.SubmissionResult, error) {
		return kaggle.SubmissionResult{}, errors.New("ambiguous HTTP429 after dispatch")
	}}
	owner = msAdvance(t, f.c, owner, provider, nil)
	if owner.Phase != ManagedStaged || owner.Input == nil {
		t.Fatal(owner)
	}
	msDue(t, f.c, owner.ID)
	owner, e := f.c.AdvanceManagedSession(context.Background(), provider, nil)
	if e == nil || owner.Phase != ManagedSubmitting || !owner.SlotHeld {
		t.Fatal("ambiguous submit released or retried", owner, e)
	}
	before, e := f.c.FiniteBundle(context.Background(), owner.BundleID)
	if e != nil {
		t.Fatal(e)
	}
	if e = f.c.Close(); e != nil {
		t.Fatal(e)
	}
	c, e := Open(f.cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	owner = msAdvance(t, c, owner, provider, nil)
	if provider.submitCalls != 1 || provider.resolveCalls != 1 || owner.Execution == nil || owner.Execution.Version != 1 || owner.Phase != ManagedRunning {
		t.Fatal("restart blindly resubmitted", owner, provider.submitCalls, provider.resolveCalls)
	}
	after, e := c.FiniteBundle(context.Background(), owner.BundleID)
	if e != nil {
		t.Fatal(e)
	}
	a, _ := contracts.Digest(before.Bundle)
	b, _ := contracts.Digest(after.Bundle)
	if a != b {
		t.Fatal("restart renewed original IDs/deadlines")
	}
}
func ScenarioManagedPersistedIntentBeforeCallIsNeverBlindResubmitted(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	owner := msCreate(t, f)
	p := &msProvider{}
	owner = msAdvance(t, f.c, owner, p, nil)
	msDue(t, f.c, owner.ID)
	claimed, action, e := f.c.managedClaim(context.Background())
	if e != nil || action != "submit" {
		t.Fatal(action, e)
	}
	if claimed.Phase != ManagedSubmitting {
		t.Fatal("intent not durable before call")
	}
	if e = f.c.Close(); e != nil {
		t.Fatal(e)
	}
	c, e := Open(f.cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	p.resolve = func(_ context.Context, i kaggle.SubmissionIntent) (kaggle.SubmissionResult, error) {
		return kaggle.SubmissionResult{Key: i.Key, BundleDigest: i.Stage.Bundle.BundleDigest, Disposition: kaggle.Unknown}, nil
	}
	owner = msAdvance(t, c, owner, p, nil)
	if p.submitCalls != 0 || p.resolveCalls != 1 || owner.Phase != ManagedSubmitting || !owner.SlotHeld {
		t.Fatal("lost pre-call window inferred absence", owner)
	}
	p.resolve = func(_ context.Context, i kaggle.SubmissionIntent) (kaggle.SubmissionResult, error) {
		return kaggle.SubmissionResult{Key: i.Key, BundleDigest: i.Stage.Bundle.BundleDigest, Disposition: kaggle.NotDispatched, NoDispatchReason: "fake confirms original request cannot materialize"}, nil
	}
	owner = msAdvance(t, c, owner, p, nil)
	if owner.Phase != ManagedStaged {
		t.Fatal(owner)
	}
	owner = msAdvance(t, c, owner, p, nil)
	if p.submitCalls != 1 || owner.Phase != ManagedRunning {
		t.Fatal("qualified non-dispatch did not permit original-intent submission", owner)
	}
}
func ScenarioManagedExternalTerminalDoesNotReleaseOrdinaryOwners(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	owner := msCreate(t, f)
	p := &msProvider{}
	owner = msAdvance(t, f.c, owner, p, nil)
	owner = msAdvance(t, f.c, owner, p, nil)
	p.observe = func(_ context.Context, ref kaggle.Ref) (kaggle.Observation, error) {
		return kaggle.Observation{Execution: ref, SubmissionKey: p.intent.Key, BundleDigest: p.intent.Stage.Bundle.BundleDigest, Terminal: true}, nil
	}
	owner = msAdvance(t, f.c, owner, p, nil)
	if owner.SlotHeld || !owner.ExecutionTerminal || owner.Phase != ManagedCollecting {
		t.Fatal(owner)
	}
	owner = msAdvance(t, f.c, owner, p, func(context.Context, ManagedSession, kaggle.Provider) (ManagedCollectionProgress, error) {
		return ManagedCollectionProgress{Complete: true}, nil
	})
	if owner.Phase != ManagedUnresolved || ingressCount(t, f.c, "owners") != 2 || ingressCount(t, f.c, "allocation_reservations") != 2 || ingressCount(t, f.c, "execution_reports") != 0 {
		t.Fatal("platform terminal manufactured member proof", owner)
	}
}
func ScenarioManagedCollectionCheckpointSurvivesLaterError(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	owner := msCreate(t, f)
	p := &msProvider{}
	owner = msAdvance(t, f.c, owner, p, nil)
	owner = msAdvance(t, f.c, owner, p, nil)
	owner = msAdvance(t, f.c, owner, p, nil)
	msDue(t, f.c, owner.ID)
	next, e := f.c.AdvanceManagedSession(context.Background(), p, func(ctx context.Context, current ManagedSession, _ kaggle.Provider) (ManagedCollectionProgress, error) {
		if _, e := f.c.SaveManagedCollectionProgress(ctx, current.ID, current.OperationRevision, ManagedCollectionProgress{Cursor: "good-prefix"}); e != nil {
			return ManagedCollectionProgress{}, e
		}
		return ManagedCollectionProgress{RetryAfter: time.Minute}, errors.New("later file HTTP429")
	})
	if e == nil || next.Cursor != "good-prefix" || !next.NextDue.After(time.Now().Add(50*time.Second)) {
		t.Fatal("good prefix lost after error", next, e)
	}
	if _, e = f.c.SaveManagedCollectionProgress(context.Background(), next.ID, next.OperationRevision, ManagedCollectionProgress{Cursor: "stale"}); !errors.Is(e, ErrManagedInvalid) {
		t.Fatal("stale callback updated cursor", e)
	}
}
func ScenarioManagedLargeValidRetryAfterDoesNotWrapDueIndex(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	owner := msCreate(t, f)
	p := &msProvider{submit: func(_ context.Context, i kaggle.SubmissionIntent) (kaggle.SubmissionResult, error) {
		return kaggle.SubmissionResult{Key: i.Key, BundleDigest: i.Stage.Bundle.BundleDigest, Disposition: kaggle.Unknown, RetryAfter: time.Duration(1<<63 - 1)}, nil
	}}
	owner = msAdvance(t, f.c, owner, p, nil)
	owner = msAdvance(t, f.c, owner, p, nil)
	var due int64
	if e := f.c.db.QueryRow("SELECT next_due FROM managed_sessions WHERE id=?", owner.ID).Scan(&due); e != nil || due <= time.Now().UnixMilli() {
		t.Fatal("valid large delay wrapped into past", due, e)
	}
	if _, e := f.c.AdvanceManagedSession(context.Background(), p, nil); !errors.Is(e, ErrManagedUnavailable) || p.resolveCalls != 0 {
		t.Fatal("rate-limit delay was ignored", e)
	}
}
func ScenarioManagedCloseCancelsJoinsAndPersistsSubmissionAmbiguity(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	owner := msCreate(t, f)
	started := make(chan struct{})
	cancelled := make(chan struct{})
	exit := make(chan struct{})
	p := &msProvider{submit: func(ctx context.Context, _ kaggle.SubmissionIntent) (kaggle.SubmissionResult, error) {
		close(started)
		<-ctx.Done()
		close(cancelled)
		<-exit
		return kaggle.SubmissionResult{}, ctx.Err()
	}}
	owner = msAdvance(t, f.c, owner, p, nil)
	msDue(t, f.c, owner.ID)
	advanced := make(chan error, 1)
	go func() { _, e := f.c.AdvanceManagedSession(context.Background(), p, nil); advanced <- e }()
	<-started
	closed := make(chan error, 1)
	go func() { closed <- f.c.Close() }()
	<-cancelled
	select {
	case e := <-closed:
		t.Fatal("authority released with live provider IO", e)
	default:
	}
	if other, e := Open(f.cfg); e == nil {
		other.Close()
		t.Fatal("new authority opened before provider IO stopped")
	}
	close(exit)
	if e := <-advanced; !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if e := <-closed; e != nil {
		t.Fatal(e)
	}
	c, e := Open(f.cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	saved, e := c.ManagedSession(context.Background(), owner.ID)
	if e != nil || saved.Phase != ManagedSubmitting || !saved.SlotHeld || saved.ActiveInstance != "" {
		t.Fatal("cancel erased ambiguous intent", saved, e)
	}
}
