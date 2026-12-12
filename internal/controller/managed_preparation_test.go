package controller

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func setManagedGate(t *testing.T, c *Controller, closed bool) contracts.ManagedPreparationStatus {
	t.Helper()
	s, err := c.ManagedPreparationStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	r := contracts.ManagedPreparationControl{SchemaVersion: 1, RequestID: randomID(), Generation: s.Generation, ExpectedRevision: s.Revision, Closed: &closed}
	s, err = c.ControlManagedPreparation(context.Background(), r)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

type gateStageProvider struct {
	*mcProvider
	c                                               *Controller
	entered, continueIO, ioReturned, continueFinish chan struct{}
}

func (p *gateStageProvider) Kind() string { return kaggle.CPUHTTPProtocol }
func (p *gateStageProvider) Stage(ctx context.Context, plan kaggle.StagePlan) (kaggle.StageResult, error) {
	close(p.entered)
	select {
	case <-p.continueIO:
	case <-ctx.Done():
		return kaggle.StageResult{}, ctx.Err()
	}
	// Actual nested controller ingress remains permitted under the original
	// whole-stage admission after the high-level gate closes.
	data := []byte("original admitted nested IO")
	if err := p.c.PublishArtifact(ctx, contracts.Hash(data), int64(len(data)), "", bytes.NewReader(data)); err != nil {
		return kaggle.StageResult{}, err
	}
	close(p.ioReturned)
	select {
	case <-p.continueFinish:
	case <-ctx.Done():
		return kaggle.StageResult{}, ctx.Err()
	}
	return p.mcProvider.Stage(ctx, plan)
}

func TestManagedPreparationDrainOwnsNestedIOThroughFinish(t *testing.T) {
	f := fcNew(t)
	fcSubmit(t, f.c, "gate-stage", nil)
	owner, _ := fcPlan(t, f)
	p := &gateStageProvider{mcProvider: mcFake(), c: f.c, entered: make(chan struct{}), continueIO: make(chan struct{}), ioReturned: make(chan struct{}), continueFinish: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, err := f.c.advanceManagedOwnerWithProvider(context.Background(), fixedCPUPlannedKind, owner.ID, func(context.Context, ManagedSession, kaggle.StagePlan) (kaggle.Provider, error) { return p, nil }, nil)
		done <- err
	}()
	ingressWait(t, p.entered)
	s := setManagedGate(t, f.c, true)
	if s.Drained || s.ActiveOperations != 1 {
		t.Fatal("active whole stage reported drained", s)
	}
	if _, err := drNext(t, f, "gate-no-seal"); !errors.Is(err, ErrManagedUnavailable) {
		t.Fatal("fresh seal crossed closed admission", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	open := false
	if _, err := f.c.ControlManagedPreparation(ctx, contracts.ManagedPreparationControl{SchemaVersion: 1, RequestID: "canceled-resume", Generation: s.Generation, ExpectedRevision: s.Revision, Closed: &open}); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled control changed admission", err)
	}
	close(p.continueIO)
	ingressWait(t, p.ioReturned)
	connection, err := f.c.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	close(p.continueFinish)
	// Network/nested IO has returned, but the owner still owes its finish
	// transaction. Gate status must not count only provider-call completion.
	s, err = f.c.ManagedPreparationStatus(context.Background())
	if err != nil || s.Drained || s.ActiveOperations != 1 {
		t.Fatal("finish metadata not included in drain", s, err)
	}
	if err = connection.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-done:
		if err != nil {
			t.Fatal("gate canceled admitted stage/nested IO", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stage did not finish")
	}
	s, err = f.c.ManagedPreparationStatus(context.Background())
	if err != nil || !s.Drained || s.ActiveOperations != 0 {
		t.Fatal("completed stage failed drain", s, err)
	}
	stored, err := f.c.ManagedSession(context.Background(), owner.ID)
	if err != nil || stored.Phase != ManagedStaged || stored.Input == nil || stored.ActiveInstance != "" {
		t.Fatal("original normal finish lost", stored, err)
	}
	if _, err = f.c.advanceManagedOwnerWithProvider(context.Background(), fixedCPUPlannedKind, owner.ID, func(context.Context, ManagedSession, kaggle.StagePlan) (kaggle.Provider, error) {
		t.Error("new setup/submit admitted while closed")
		return p, nil
	}, nil); !errors.Is(err, ErrManagedUnavailable) {
		t.Fatal(err)
	}
}

func TestManagedPreparationSealsFenceCommitAndReplay(t *testing.T) {
	for _, standing := range []bool{false, true} {
		name := "direct"
		if standing {
			name = "standing"
		}
		t.Run(name, func(t *testing.T) {
			f := fcNew(t)
			fcSubmit(t, f.c, "seal-fence", nil)
			entered, release := make(chan struct{}), make(chan struct{})
			defer ingressUnblock(release)
			f.c.testCommitBoundary = func(op string, committed bool) error {
				if op == "request" && !committed {
					close(entered)
					<-release
				}
				return nil
			}
			defer func() { f.c.testCommitBoundary = nil }()
			cfg := ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}
			r := standingCPURequest()
			seal := func() (ManagedSession, error) {
				if standing {
					return f.c.IssueStandingKaggleCPU(context.Background(), cfg, r)
				}
				return f.c.CreateKaggleCPUSession(context.Background(), cfg, f.request)
			}
			done := make(chan error, 1)
			go func() { _, err := seal(); done <- err }()
			ingressWait(t, entered)
			closed := true
			control := make(chan error, 1)
			go func() {
				_, err := f.c.ControlManagedPreparation(context.Background(), contracts.ManagedPreparationControl{SchemaVersion: 1, RequestID: "close-during-seal", Generation: f.c.instance, ExpectedRevision: 0, Closed: &closed})
				control <- err
			}()
			select {
			case err := <-control:
				t.Fatal("gate acknowledged drained before seal commit", err)
			case <-time.After(50 * time.Millisecond):
			}
			close(release)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if err := <-control; err != nil {
				t.Fatal(err)
			}
			f.c.testCommitBoundary = nil
			if _, err := seal(); err != nil {
				t.Fatal("original cached seal replay blocked/rewritten", err)
			}
			if standing {
				r.Ordinal++
			} else {
				f.request.RequestID = "closed-next"
				f.request.BundleID = "closed-next"
			}
			if _, err := seal(); !errors.Is(err, ErrManagedUnavailable) {
				t.Fatal("new seal admitted after closed commit fence", err)
			}
		})
	}
}

func TestManagedPreparationControlJournalFailureReplayAndNonceIdentity(t *testing.T) {
	for _, committed := range []bool{false, true} {
		name := "rollback"
		if committed {
			name = "lost-commit-reply"
		}
		t.Run(name, func(t *testing.T) {
			f := fcNew(t)
			closed := true
			r := contracts.ManagedPreparationControl{SchemaVersion: 1, RequestID: "original-control", Generation: f.c.instance, ExpectedRevision: 0, Closed: &closed}
			fault := errors.New("synthetic control commit failure")
			f.c.testCommitBoundary = func(op string, done bool) error {
				if op == "managed-preparation-control" && done == committed {
					return fault
				}
				return nil
			}
			if _, err := f.c.ControlManagedPreparation(context.Background(), r); !errors.Is(err, fault) {
				t.Fatal(err)
			}
			f.c.testCommitBoundary = nil
			s, err := f.c.ManagedPreparationStatus(context.Background())
			if err != nil || s.Closed || s.Revision != 0 {
				t.Fatal("failed control falsely applied mode", s, err)
			}
			s, err = f.c.ControlManagedPreparation(context.Background(), r)
			if err != nil || !s.Closed || s.Revision != 1 {
				t.Fatal("same intent recovery failed", s, err)
			}
			setManagedGate(t, f.c, false)
			latest := setManagedGate(t, f.c, true)
			open := false
			changed := r
			changed.ExpectedRevision = latest.Revision
			changed.Closed = &open
			if _, err = f.c.ControlManagedPreparation(context.Background(), changed); !errors.Is(err, ErrManagedPreparationConflict) {
				t.Fatal("reused older nonce changed its body after intervening controls", err)
			}
		})
	}
}

func TestManagedPreparationCancelledSelectedStaysClosed(t *testing.T) {
	f := cmNew(t)
	setManagedGate(t, f.f.c, true)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	setup := func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		calls++
		return kaggle.CPUHTTPConfig{}, errors.New("closed canceled selection reached provider setup")
	}
	_, err := f.f.c.advanceKaggleCPUOwner(ctx, f.owner.ID, setup, f.f.c.CollectManagedOutputs)
	if !errors.Is(err, context.Canceled) || calls != 0 {
		t.Fatal("closed canceled selection admitted provider work", err, calls)
	}
	s, err := f.f.c.ManagedPreparationStatus(context.Background())
	if err != nil || !s.Drained || s.ActiveOperations != 0 {
		t.Fatal(s, err)
	}
	var active string
	if err = f.f.c.db.QueryRow("SELECT active_instance FROM managed_sessions WHERE id=?", f.owner.ID).Scan(&active); err != nil || active != "" {
		t.Fatal("closed cancellation took new claim", active, err)
	}
}

func TestManagedPreparationBootClosedStaleRecoveryAndControlGeneration(t *testing.T) {
	f := fcNew(t)
	fcSubmit(t, f.c, "closed-boot", nil)
	owner, _ := fcPlan(t, f)
	claimed, _, err := f.c.managedClaimOwner(context.Background(), fixedCPUPlannedKind, owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	oldGeneration := f.c.instance
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := f.cfg
	cfg.ManagedPreparationClosed = true
	c := ingressOpen(t, cfg)
	s, err := c.ManagedPreparationStatus(context.Background())
	if err != nil || !s.Closed || !s.Drained {
		t.Fatal("recovery boot not closed", s, err)
	}
	if _, _, err = c.managedClaimOwner(context.Background(), fixedCPUPlannedKind, owner.ID); !errors.Is(err, ErrManagedUnavailable) {
		t.Fatal("closed recovery took a new claim", err)
	}
	after, err := c.ManagedSession(context.Background(), owner.ID)
	if err != nil || after.ActiveInstance != "" || after.OperationRevision != claimed.OperationRevision || after.Phase != claimed.Phase || after.Input != nil || after.PreparedSource != nil {
		t.Fatal("stale marker recovery altered external effects/claimed new work", after, err)
	}
	closed := true
	request := contracts.ManagedPreparationControl{SchemaVersion: 1, RequestID: "old-control", Generation: oldGeneration, ExpectedRevision: 0, Closed: &closed}
	if _, err = c.ControlManagedPreparation(context.Background(), request); !errors.Is(err, ErrManagedPreparationConflict) {
		t.Fatal("stale process control accepted", err)
	}
	request.Generation = c.instance
	first, err := c.ControlManagedPreparation(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.ControlManagedPreparation(context.Background(), request)
	if err != nil || first.Revision != second.Revision {
		t.Fatal("lost control reply replay changed revision", err)
	}
	setManagedGate(t, c, false)
	setManagedGate(t, c, true)
	if _, err = c.ControlManagedPreparation(context.Background(), request); !errors.Is(err, ErrManagedPreparationConflict) {
		t.Fatal("delayed old control crossed newer revision", err)
	}
}
