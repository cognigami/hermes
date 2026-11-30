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

func cpiFresh(f *fcFixture) KaggleCPUPlanRequest {
	r := f.request
	r.RequestID, r.BundleID = "issuance-next-request", "issuance-next-bundle"
	r.MemberLimit = 1
	return r
}
func cpiSnapshot(t *testing.T, c *Controller) []byte {
	t.Helper()
	counts := map[string]int{}
	for _, table := range []string{"requests", "managed_sessions", "finite_exports", "finite_members", "host_bindings", "assignments", "owners", "unit_attempts", "allocation_reservations", "artifacts"} {
		counts[table] = ingressCount(t, c, table)
	}
	var retained int64
	if err := c.db.QueryRow("SELECT bytes FROM controller_retained WHERE id=1").Scan(&retained); err != nil {
		t.Fatal(err)
	}
	return encoded(struct {
		Counts   map[string]int
		Retained int64
	}{counts, retained})
}
func cpiHard(t *testing.T, err error) {
	t.Helper()
	if err == nil || err == ErrManagedUnavailable || err == ErrFiniteUnavailable || err == ErrControllerCapacity {
		t.Fatal("hard invalid setup became a waitable outcome", err)
	}
	if _, expired := err.(*KaggleCPUPlanExpiredError); expired {
		t.Fatal("hard invalid setup became expiry")
	}
}

func TestCPUPlanIssuanceDirectWaitOutcomesAndValidationBeforeCap(t *testing.T) {
	ctx := context.Background()
	t.Run("empty-ready-pool", func(t *testing.T) {
		f := fcNew(t)
		before := cpiSnapshot(t, f.c)
		_, err := f.c.CreateKaggleCPUSession(ctx, ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, f.request)
		if err != ErrFiniteUnavailable || !bytes.Equal(before, cpiSnapshot(t, f.c)) {
			t.Fatal("empty selection was not direct/atomic", err)
		}
	})
	t.Run("ordinary-final-admission-helper", func(t *testing.T) {
		f := fcNew(t)
		fcSubmit(t, f.c, "admission", nil)
		_, original := fcPlan(t, f)
		before := cpiSnapshot(t, f.c)
		// The selector already checks this same output budget. A low ceiling
		// before Create correctly yields no eligible member, not final admission.
		// Exercise the final guard directly with authentic sealed membership and
		// controlled policy input; both helper transactions are rolled back.
		complete := func(policy contracts.ResourcePolicy) error {
			tx, err := f.c.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			bundle := original.Bundle
			bundle.Members = append([]contracts.FiniteMember(nil), bundle.Members...)
			bundle.Blobs = nil // Completion reconstructs verified inventory.
			_, err = f.c.completeFiniteBundle(tx, bundle, original.Bundle.Members[0].Work.Budget, f.request.StopNewUnitsAt, policy, bundle.ExportRevision)
			return err
		}
		policy := copyFixturePolicy(t, f.cfg.ResourcePolicy)
		if err := complete(policy); err != nil {
			t.Fatal("valid final-admission control failed", err)
		}
		for i := range policy.Hosts {
			if policy.Hosts[i].HostID == policy.ControllerHostID {
				policy.Hosts[i].Limits.SpoolBytes = policy.Hosts[i].Baseline.SpoolBytes + (1 << 20)
			}
		}
		if err := complete(policy); err != ErrControllerCapacity {
			t.Fatal("final helper lost direct ordinary admission outcome", err)
		}
		stored, err := f.c.FiniteBundle(ctx, original.Bundle.BundleID)
		if err != nil || !bytes.Equal(encoded(stored), encoded(original)) || !bytes.Equal(before, cpiSnapshot(t, f.c)) {
			t.Fatal("final-admission helper rollback changed original authority", err)
		}
	})
	for _, mode := range []string{"cap", "approval", "member", "process", "horizon", "expired-and-horizon", "duplicate-bundle", "native-identity", "host-binding"} {
		t.Run(mode, func(t *testing.T) {
			f := fcNew(t)
			fcSubmit(t, f.c, "cap-ready", nil)
			cfg := ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}
			first := f.request
			first.MemberLimit = 1
			if _, err := f.c.CreateKaggleCPUSession(ctx, cfg, first); err != nil {
				t.Fatal(err)
			}
			r := cpiFresh(f)
			switch mode {
			case "approval":
				if err := f.c.ConfigureKaggleCPUPlanning(ctx, f.profile, "cpu-budget", nil); err != nil {
					t.Fatal(err)
				}
			case "member":
				r.MemberLimit = 5
			case "process":
				cfg.WorkersPerSession = 5
			case "horizon":
				r.HandoffDeadline = r.HandoffDeadline.Add(2 * time.Hour)
			case "expired-and-horizon":
				r.StopNewUnitsAt = time.Now().Add(-time.Hour)
				r.HandoffDeadline = r.HandoffDeadline.Add(2 * time.Hour)
			case "duplicate-bundle":
				r.BundleID = first.BundleID
			case "native-identity":
				policy := copyFixturePolicy(t, f.cfg.ResourcePolicy)
				policy.Revision++
				h := policy.Hosts[0]
				h.HostID = r.Identity().HostID
				h.WorkerID = ""
				policy.Hosts = append(policy.Hosts, h)
				ingressPolicyChange(t, f.c, policy)
			case "host-binding":
				// A preexisting foreign binding is a setup conflict, not capacity.
				if _, err := f.c.db.Exec("INSERT INTO host_bindings VALUES(?,?)", r.Identity().HostID, "foreign-existing-worker"); err != nil {
					t.Fatal(err)
				}
			}
			before := cpiSnapshot(t, f.c)
			_, err := f.c.CreateKaggleCPUSession(ctx, cfg, r)
			if mode == "cap" {
				if err != ErrManagedUnavailable {
					t.Fatal("held cap was not direct", err)
				}
			} else {
				cpiHard(t, err)
			}
			if !bytes.Equal(before, cpiSnapshot(t, f.c)) {
				t.Fatal("failed planning left partial reservations")
			}
		})
	}
}

func TestCPUPlanExpiryIsDirectSpecificAndCPUOnly(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	r := f.request
	r.StopNewUnitsAt = time.Now().Add(-time.Hour)
	before := cpiSnapshot(t, f.c)
	_, err := f.c.CreateKaggleCPUSession(ctx, ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, r)
	expired, ok := err.(*KaggleCPUPlanExpiredError)
	if !ok || !errors.Is(expired, ErrFiniteInvalid) || errors.Is(expired, ErrFiniteUnavailable) || !bytes.Equal(before, cpiSnapshot(t, f.c)) {
		t.Fatal("early expiry type/family/scope changed", err)
	}
	_, ok = errors.Join(err, errors.New("independent fatal cause")).(*KaggleCPUPlanExpiredError)
	if ok {
		t.Fatal("mixed expiry became a directly ignorable result")
	}
	fcSubmit(t, f.c, "late-expiry", nil)
	_, env := fcPlan(t, f)
	// Deterministic exact late-guard unit: retain real sealed assignments and
	// supply an expired stop to the completion helper. No clock sleep/hook.
	for _, cpu := range []bool{true, false} {
		tx, err := f.c.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		policy, err := f.c.policy(tx)
		if err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
		bundle := env.Bundle
		bundle.Members = append([]contracts.FiniteMember(nil), bundle.Members...)
		bundle.Blobs = nil // Completion reconstructs the catalog inventory.
		if !cpu {
			bundle.KaggleCPU = nil
		}
		_, err = f.c.completeFiniteBundle(tx, bundle, env.Bundle.Members[0].Work.Budget, time.Now().Add(-time.Hour), policy, bundle.ExportRevision)
		tx.Rollback()
		_, direct := err.(*KaggleCPUPlanExpiredError)
		if direct != cpu || !errors.Is(err, ErrFiniteUnavailable) {
			t.Fatal("late expiry leaked to native path or lost original family", cpu, err)
		}
	}
}

func TestCPUPlanSetupReadOnlyCatalogBaselineAndExpiry(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	cfg := ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}
	agent := f.runtime.Executable
	before := cpiSnapshot(t, f.c)
	if err := f.c.ValidateKaggleCPUPlanSetup(ctx, cfg, f.request, agent, 1<<20); err != nil {
		t.Fatal("no-ready setup preflight selected work/reserved cap", err)
	}
	for _, mode := range []string{"agent-missing", "agent-size", "budget-zero", "budget-agent-lower-bound", "budget-baseline", "member", "process", "horizon", "expired-bad-budget"} {
		r, a, limits, budget := f.request, agent, cfg, int64(1<<20)
		switch mode {
		case "agent-missing":
			a.Digest = contracts.Hash([]byte("not in verified catalog"))
		case "agent-size":
			a.Size++
		case "budget-zero":
			budget = 0
		case "budget-agent-lower-bound":
			budget = a.Size - 1
		case "budget-baseline":
			budget = 9 << 20
		case "member":
			r.MemberLimit = 5
		case "process":
			limits.WorkersPerSession = 5
		case "horizon":
			r.HandoffDeadline = r.HandoffDeadline.Add(2 * time.Hour)
		case "expired-bad-budget":
			r.StopNewUnitsAt = time.Now().Add(-time.Hour)
			budget = a.Size - 1
		}
		cpiHard(t, f.c.ValidateKaggleCPUPlanSetup(ctx, limits, r, a, budget))
	}
	r := f.request
	r.StopNewUnitsAt = time.Now().Add(-time.Hour)
	err := f.c.ValidateKaggleCPUPlanSetup(ctx, cfg, r, agent, 1<<20)
	if _, ok := err.(*KaggleCPUPlanExpiredError); !ok || !errors.Is(err, ErrFiniteInvalid) {
		t.Fatal("otherwise-valid expired setup not distinguishable", err)
	}
	if !bytes.Equal(before, cpiSnapshot(t, f.c)) {
		t.Fatal("static setup mutated catalog/requests/owners/resources")
	}
}

func TestCPUPlanSetupOriginalRightsWithoutAdoptionOrCurrentTemplate(t *testing.T) {
	f := fcNew(t)
	fcSubmit(t, f.c, "original-setup", nil)
	cfg := ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}
	owner, err := f.c.CreateKaggleCPUSession(context.Background(), cfg, f.request)
	if err != nil {
		t.Fatal(err)
	}
	original, err := f.c.FiniteBundle(context.Background(), owner.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := context.Background()
	before := cpiSnapshot(t, c)
	if err = c.ValidateKaggleCPUPlanSetup(ctx, cfg, f.request, f.runtime.Executable, 1<<20); err != nil {
		t.Fatal("old static authority required fresh planning permission", err)
	}
	replayed, err := c.CreateKaggleCPUSession(ctx, cfg, f.request)
	if err != nil || !bytes.Equal(encoded(owner), encoded(replayed)) {
		t.Fatal("genuine replay did not precede current approval/full cap", err)
	}
	if !bytes.Equal(before, cpiSnapshot(t, c)) {
		t.Fatal("old setup/replay changed durable authority")
	}
	policy := copyFixturePolicy(t, f.cfg.ResourcePolicy)
	policy.Revision++
	for i := range policy.Hosts {
		if policy.Hosts[i].HostID == "cpu-budget" {
			policy.Hosts[i].Baseline.SpoolBytes = 512 << 10
			policy.Hosts[i].MaxAssignments = 1
		}
	}
	ingressPolicyChange(t, c, policy)
	if err = c.ConfigureKaggleCPUPlanning(ctx, f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.runtime}); err != nil {
		t.Fatal(err)
	}
	if err = c.ValidateKaggleCPUPlanSetup(ctx, cfg, f.request, f.runtime.Executable, 1<<20); err != nil {
		t.Fatal("changed current template replaced original member/baseline authority", err)
	}
	changed := f.request
	changed.RequestID = "different-request-cannot-adopt"
	changed.MemberLimit = 1
	if err = c.ValidateKaggleCPUPlanSetup(ctx, cfg, changed, f.runtime.Executable, 1<<20); err != nil {
		t.Fatal("static check incorrectly impersonated request replay", err)
	}
	_, err = c.CreateKaggleCPUSession(ctx, cfg, changed)
	cpiHard(t, err) // Same derived owner is NOT permission to adopt it.
	stored, err := c.FiniteBundle(ctx, owner.BundleID)
	if err != nil || !bytes.Equal(encoded(original), encoded(stored)) {
		t.Fatal("setup changed issued rights", err)
	}
}

func TestCPUPlanSetupForeignOwnerKindAndPinnedBudget(t *testing.T) {
	// Obtain a real charged source pin through existing local protocol fixture.
	f := cmNew(t)
	owner, err := cmAdvance(t, f.f.c, f, f.setup, nil)
	if err != nil || owner.PreparedSource == nil {
		t.Fatal(err)
	}
	cfg := ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}
	if err = f.f.c.ValidateKaggleCPUPlanSetup(context.Background(), cfg, f.f.request, f.f.runtime.Executable, 1); err != nil {
		t.Fatal("pinned opaque source was re-budgeted from changed config", err)
	}
	// Negative fixture only: retain the row/bundle/slot but present a foreign
	// provider kind. This must be hard conflict, never owner adoption.
	tx, err := f.f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	owner.ProviderKind = kaggle.FakeNativeDarwin
	if err = managedSave(tx, owner); err == nil {
		err = tx.Commit()
	} else {
		tx.Rollback()
	}
	if err != nil {
		t.Fatal(err)
	}
	cpiHard(t, f.f.c.ValidateKaggleCPUPlanSetup(context.Background(), cfg, f.f.request, f.f.runtime.Executable, 1<<20))
	changed := f.f.request
	changed.RequestID = "foreign-owner-no-adoption"
	_, err = f.f.c.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, changed)
	cpiHard(t, err)
}

func TestCPUPlanIssuedReplayAfterOriginalCutoffWithNoFreshAuthority(t *testing.T) {
	f := fcNew(t)
	fcSubmit(t, f.c, "temporal-replay", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cfg := ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}
	request := f.request
	request.StopNewUnitsAt = time.Now().Add(3 * time.Second)
	request.TerminateAt = request.StopNewUnitsAt.Add(time.Minute)
	request.HandoffDeadline = request.StopNewUnitsAt.Add(2 * time.Minute)
	owner, err := f.c.CreateKaggleCPUSession(ctx, cfg, request)
	if err != nil {
		t.Fatal("short original request was not actually issued", err)
	}
	original, err := f.c.FiniteBundle(ctx, owner.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range original.Bundle.Members {
		if !member.Work.Assignment.StopNewUnitsAt.Equal(request.StopNewUnitsAt) {
			t.Fatal("member did not retain actual original cutoff")
		}
	}
	if err = f.c.ConfigureKaggleCPUPlanning(ctx, f.profile, "cpu-budget", nil); err != nil {
		t.Fatal(err)
	}
	before := cpiSnapshot(t, f.c)
	var attempts int
	if err = f.c.db.QueryRow("SELECT sum(attempts) FROM unit_attempts").Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	// Explicitly authorized temporal contract test: wait for this already issued
	// immutable cutoff, not an arbitrary coordination delay or a renewed window.
	timer := time.NewTimer(time.Until(request.StopNewUnitsAt))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal("original cutoff exceeded bounded test lifetime", ctx.Err())
	}
	if time.Now().Before(request.StopNewUnitsAt) {
		t.Fatal("replay did not occur after original cutoff")
	}
	replayed, err := f.c.CreateKaggleCPUSession(ctx, cfg, request)
	if err != nil || !bytes.Equal(encoded(owner), encoded(replayed)) {
		t.Fatal("issued cache did not precede expired cutoff/disabled approval/full cap", err)
	}
	after, err := f.c.FiniteBundle(ctx, owner.BundleID)
	if err != nil || !bytes.Equal(encoded(original), encoded(after)) || !bytes.Equal(before, cpiSnapshot(t, f.c)) {
		t.Fatal("expired replay changed original rights or duplicate owner/charge", err)
	}
	var afterAttempts int
	if err = f.c.db.QueryRow("SELECT sum(attempts) FROM unit_attempts").Scan(&afterAttempts); err != nil || attempts != afterAttempts {
		t.Fatal("expired replay repeated attempts", err)
	}
}
