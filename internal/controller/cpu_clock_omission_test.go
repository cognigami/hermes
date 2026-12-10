package controller

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func clockOmittedCPU(t *testing.T) *cmFixture {
	t.Helper()
	f := fcNew(t)
	f.profile.MaxSessionSeconds = 0
	f.request.StopNewUnitsAt, f.request.TerminateAt, f.request.HandoffDeadline = time.Time{}, time.Time{}, time.Time{}
	if err := f.c.ConfigureKaggleCPUPlanning(context.Background(), f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.runtime}); err != nil {
		t.Fatal(err)
	}
	fcSubmit(t, f.c, "omitted-clocks", nil)
	owner, envelope := fcPlan(t, f)
	plan := kaggle.StagePlan{Key: owner.StageKey, Bundle: envelope, WorkersPerSession: owner.WorkersPerSession}
	profile, _ := contracts.Digest(f.profile)
	input := kaggle.ProvisionedCPUInput{Ref: kaggle.Ref{Owner: "inputs", Slug: "qualified-private", Version: 3, Private: true}, BundleDigest: envelope.BundleDigest, ProfileDigest: profile, Inventory: envelope.Bundle.Blobs}
	source, err := kaggle.GenerateNotebook(plan, kaggle.TrustedBootstrapSpec{Input: input, SubmissionKey: owner.SubmissionKey, InputRoot: "/input", AgentPath: "/input/agent", AgentArtifact: f.runtime.Executable, AgentVersion: "fixture", Runtimes: []agent.FiniteRuntimeBinding{{Reference: f.runtime, Argv: []string{"/input/runtime"}}}, PrivateRoot: "/private", SavedWorkingRoot: "/working", PublicationRoot: "/working/compact", MetadataDirectory: "/metadata", DeploymentBudgetBytes: 1 << 20, MaxArtifactBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	fixture := &cmFixture{f: f, owner: owner, env: envelope, plan: plan, input: input, source: source, files: map[string][]byte{}}
	fixture.server = httptest.NewTLSServer(http.HandlerFunc(fixture.serve))
	t.Cleanup(fixture.server.Close)
	return fixture
}

func TestCPUClockOmissionSealsSubmitsAndPreservesUnknownEffectsOnRestart(t *testing.T) {
	f := clockOmittedCPU(t)
	ctx := context.Background()
	for _, member := range f.env.Bundle.Members {
		if !member.Work.Assignment.ExecutionClocksOmitted() {
			t.Fatal("planner manufactured assignment timestamps")
		}
	}
	if err := f.f.c.ValidateKaggleCPUPlanSetup(ctx, ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, f.f.request, f.f.runtime.Executable, 1<<20); err != nil {
		t.Fatal("omitted clocks treated as expired during setup", err)
	}
	owner, err := cmAdvance(t, f.f.c, f, f.setup, f.f.c.CollectManagedOutputs)
	if err != nil || owner.Phase != ManagedStaged || owner.PreparedSource == nil {
		t.Fatal("omitted clocks retired before stage", owner, err)
	}
	pinned := *owner.PreparedSource
	owner, err = cmAdvance(t, f.f.c, f, f.setup, f.f.c.CollectManagedOutputs)
	if err == nil || owner.Phase != ManagedSubmitting || owner.CandidateExecution == nil || owner.Execution != nil || !owner.SlotHeld || f.saves.Load() != 1 {
		t.Fatal("omitted clocks refused submit or erased unknown effect", owner, err)
	}
	if err = f.f.c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := Open(f.f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// A changed current approval cannot reinterpret an original sealed owner.
	bounded := f.f.profile
	bounded.MaxSessionSeconds = 3600
	if err = c.ConfigureKaggleCPUPlanning(ctx, bounded, "cpu-budget", []contracts.FiniteRuntimeRef{f.f.runtime}); err != nil {
		t.Fatal(err)
	}
	replayed, err := c.CreateKaggleCPUSession(ctx, ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, f.f.request)
	if err != nil || replayed.ID != owner.ID || replayed.BundleDigest != owner.BundleDigest {
		t.Fatal("changed approval reinterpreted cached seal", replayed, err)
	}
	msDue(t, c, owner.ID)
	owner, err = c.advanceKaggleCPUOwner(ctx, owner.ID, f.setup, c.CollectManagedOutputs)
	if err == nil || owner.Phase != ManagedSubmitting || owner.ClosureReason != "" || !owner.SlotHeld || f.saves.Load() != 1 {
		t.Fatal("restart retired or resubmitted unknown effect", owner, err)
	}
	f.correlate.Store(1)
	owner, err = cmAdvance(t, c, f, f.setup, c.CollectManagedOutputs)
	if err != nil || owner.Phase != ManagedRunning || owner.Execution == nil || owner.Execution.Version != 7 || *owner.PreparedSource != pinned || f.saves.Load() != 1 {
		t.Fatal("exact read-only resolve did not retain source/owner", owner, err)
	}
	envelope, err := c.FiniteBundle(ctx, owner.BundleID)
	if err != nil || !bytes.Equal(encoded(envelope), encoded(f.env)) || ingressCount(t, c, "owners") != len(f.env.Bundle.Members) || ingressCount(t, c, "terminal_evidence") != 0 {
		t.Fatal("restart rewrote issued rights or refunded ownership", err)
	}
}

func TestCPUClockOmissionFreshProfileContradictionsFailBeforeSeal(t *testing.T) {
	for _, omittedProfile := range []bool{false, true} {
		t.Run(map[bool]string{false: "bounded_profile", true: "omitted_profile"}[omittedProfile], func(t *testing.T) {
			f := fcNew(t)
			if omittedProfile {
				f.profile.MaxSessionSeconds = 0
				if err := f.c.ConfigureKaggleCPUPlanning(context.Background(), f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.runtime}); err != nil {
					t.Fatal(err)
				}
			} else {
				f.request.StopNewUnitsAt, f.request.TerminateAt, f.request.HandoffDeadline = time.Time{}, time.Time{}, time.Time{}
			}
			fcSubmit(t, f.c, "contradiction", nil)
			cfg := ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}
			if err := f.c.ValidateKaggleCPUPlanSetup(context.Background(), cfg, f.request, f.runtime.Executable, 1<<20); !errors.Is(err, ErrFiniteInvalid) {
				t.Fatal("contradiction passed setup", err)
			}
			if _, err := f.c.CreateKaggleCPUSession(context.Background(), cfg, f.request); !errors.Is(err, ErrFiniteInvalid) || ingressCount(t, f.c, "assignments") != 0 || ingressCount(t, f.c, "managed_sessions") != 0 {
				t.Fatal("contradiction issued assignments or owner", err)
			}
		})
	}
}

func TestCPUClockOmissionStandingDispatchCutoffDoesNotBecomeExecutionClock(t *testing.T) {
	f := clockOmittedCPU(t)
	ctx := context.Background()
	request := standingCPURequest()
	request.StopAfterMillis, request.TerminateAfterMillis, request.HandoffAfterMillis = 0, 0, 0
	cutoff := time.Now().Add(200 * time.Millisecond)
	request.DispatchUntil = &cutoff
	// The first clock-omitted owner already holds both ready units. A new
	// independent submission supplies this standing seal's distinct work.
	fcSubmit(t, f.f.c, "standing-clockless", nil)
	owner, err := f.f.c.IssueStandingKaggleCPU(ctx, ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, request)
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := f.f.c.FiniteBundle(ctx, owner.BundleID)
	if err != nil || !envelope.Bundle.Members[0].Work.Assignment.ExecutionClocksOmitted() {
		t.Fatal("standing omission manufactured relative timestamps", err)
	}
	standingCPUWaitUntil(t, cutoff)
	request.Ordinal++
	if _, err = f.f.c.IssueStandingKaggleCPU(ctx, ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, request); err != ErrStandingCPUComplete {
		t.Fatal("dispatch cutoff admitted a fresh seal", err)
	}
	retained, err := f.f.c.ManagedSession(ctx, owner.ID)
	if err != nil || retained.Phase != ManagedSealed || !retained.SlotHeld {
		t.Fatal("dispatch cutoff retired existing execution rights", retained, err)
	}
	tx, err := f.f.c.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, expired, err := cpuUnsubmittedExpiryPlan(tx, retained)
	tx.Rollback()
	if err != nil || expired {
		t.Fatal("omission became pre-submit expiry", expired, err)
	}
}

func TestCPUClockOmissionExplicitDrainRetainsRequestedCutoff(t *testing.T) {
	for _, omitted := range []bool{false, true} {
		t.Run(map[bool]string{false: "legacy", true: "omitted"}[omitted], func(t *testing.T) {
			var f *fcFixture
			var envelope contracts.FiniteBundleEnvelope
			if omitted {
				fixture := clockOmittedCPU(t)
				f, envelope = fixture.f, fixture.env
			} else {
				f = fcNew(t)
				fcSubmit(t, f.c, "bounded-drain", nil)
				_, envelope = fcPlan(t, f)
			}
			a := *envelope.Bundle.Members[0].Work.Assignment
			first := time.Now().UTC().Add(time.Minute)
			for _, requested := range []time.Time{first, first.Add(time.Minute), first.Add(-time.Second)} {
				tx, err := f.c.db.BeginTx(context.Background(), nil)
				if err != nil {
					t.Fatal(err)
				}
				if err = f.c.enqueueDrain(tx, a, requested); err != nil {
					tx.Rollback()
					t.Fatal(err)
				}
				if err = tx.Commit(); err != nil {
					t.Fatal(err)
				}
				var value string
				if err = f.c.db.QueryRow("SELECT terminate_at FROM assignment_controls WHERE assignment_id=?", a.AssignmentID).Scan(&value); err != nil {
					t.Fatal(err)
				}
				actual, err := time.Parse(time.RFC3339Nano, value)
				want := first
				if requested.Before(want) {
					want = requested
				}
				if err != nil || !actual.Equal(want) {
					t.Fatal("explicit drain became absent/year-zero/extended", actual, want, err)
				}
			}
		})
	}
}
