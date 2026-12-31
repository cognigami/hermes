package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"hermes/testdata/synthetic"
)

// The input and CPU servers are local protocol fixtures. Uploaded bytes,
// dataset creation/readiness and source pinning are real controller paths; no
// notebook/application/provider-account execution is implied.
func cueFixture(t *testing.T, mode string) (*ciFixture, time.Time) {
	t.Helper()
	f := fcNew(t)
	fcSubmit(t, f.c, "unsubmitted-expiry", nil)
	stop := time.Now().UTC().Add(700 * time.Millisecond)
	f.request.MemberLimit = 2
	f.request.StopNewUnitsAt = stop
	f.request.TerminateAt = stop.Add(5 * time.Second)
	f.request.HandoffDeadline = stop.Add(10 * time.Second)
	var owner ManagedSession
	var err error
	if strings.HasPrefix(mode, "standing-") {
		owner, err = f.c.IssueStandingKaggleCPU(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, cueStandingRequest(1))
	} else {
		owner, err = f.c.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, f.request)
	}
	if err != nil {
		t.Fatal(err)
	}
	env, err := f.c.FiniteBundle(context.Background(), owner.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	stop = env.Bundle.Members[0].Work.Assignment.StopNewUnitsAt
	profile, _ := contracts.Digest(env.Bundle.KaggleCPU.Profile)
	cm := &cmFixture{f: f, owner: owner, env: env, plan: kaggle.StagePlan{Key: owner.StageKey, Bundle: env, WorkersPerSession: 1}, input: kaggle.ProvisionedCPUInput{Ref: kaggle.Ref{Owner: "inputs", Slug: "original-expiring-input", Version: 1, Private: true}, BundleDigest: env.BundleDigest, ProfileDigest: profile, Inventory: env.Bundle.Blobs}, files: map[string][]byte{}}
	ci := &ciFixture{cmFixture: cm, t: t}
	ci.dataset = kaggle.CPUInputDatasetSpec{Owner: cm.input.Ref.Owner, Slug: cm.input.Ref.Slug, Title: "Expiring synthetic input", LicenseName: "other"}
	ci.ready.Store(true)
	ci.correlate.Store(1)
	if mode == "incomplete" {
		ci.failure.Store(2)
	}
	ci.manifest, err = kaggle.BuildCPUInputManifest(cm.plan, f.runtime.Executable)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		delayed := strings.HasSuffix(mode, "ready") && strings.HasSuffix(r.URL.Path, "/GetDataset")
		delayed = delayed || (mode == "incomplete" && r.Method == http.MethodPut && r.URL.Path == "/upload/1")
		lost := mode == "lost-save" && strings.HasSuffix(r.URL.Path, "/SaveKernel")
		if delayed || lost {
			select {
			case <-time.After(time.Until(stop) + 20*time.Millisecond):
			case <-r.Context().Done():
				return
			}
		}
		if lost {
			ci.saves.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(503)
			_ = json.NewEncoder(w).Encode(map[string]any{})
			return
		}
		ci.serveInput(w, r)
	}))
	ci.server = server
	t.Cleanup(server.Close)
	return ci, stop
}
func cueStandingRequest(ordinal int64) contracts.StandingCPUPlanRequest {
	cap := int64(2)
	return contracts.StandingCPUPlanRequest{SchemaVersion: 1, ServiceID: "expiry-standing", Ordinal: ordinal, ConfigurationDigest: contracts.Hash([]byte("frozen-expiry-service")), MemberLimit: 2, StopAfterMillis: 700, TerminateAfterMillis: 5700, HandoffAfterMillis: 10700, MaxSealedBatches: &cap}
}
func TestCPUUnsubmittedExpiryStandingFreshOrdinalUsesOriginalCapAndWindows(t *testing.T) {
	f, _ := cueFixture(t, "standing-ready")
	owner, err := cueAdvance(t, f)
	if err != nil || owner.Phase != ManagedClosed {
		t.Fatal("expired standing original did not retire", owner, err)
	}
	cached, err := f.f.c.IssueStandingKaggleCPU(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, cueStandingRequest(1))
	if err != nil || cached.ID != owner.ID {
		t.Fatal("standing old replay renewed identity/rights", err)
	}
	second, err := f.f.c.IssueStandingKaggleCPU(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, cueStandingRequest(2))
	if err != nil || second.ID == owner.ID {
		t.Fatal("normal standing next ordinal wedged at one slot", second, err)
	}
	env, err := f.f.c.FiniteBundle(context.Background(), second.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	if !env.Bundle.Members[0].Work.Assignment.StopNewUnitsAt.After(f.env.Bundle.Members[0].Work.Assignment.StopNewUnitsAt) {
		t.Fatal("new ordinal inherited expired old window")
	}
	if _, err = f.f.c.IssueStandingKaggleCPU(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, cueStandingRequest(3)); err != ErrStandingCPUComplete {
		t.Fatal("retired unsubmitted seal erased explicit standing lifetime count", err)
	}
	if f.saves.Load() != 0 {
		t.Fatal("retired old standing slug was repushed")
	}
}
func TestCPUUnsubmittedExpiryIncompletePUTEffectsRemainProtectedWithoutReplay(t *testing.T) {
	f, _ := cueFixture(t, "incomplete")
	owner, err := cueAdvance(t, f)
	if err == nil || owner.Phase != ManagedClosed || owner.ClosureReason != cpuUnsubmittedStartExpired || owner.SlotHeld || owner.ExecutionTerminal || owner.Input != nil || f.saves.Load() != 0 {
		t.Fatal("expired incomplete input did not retire only never-submitted execution", owner, err)
	}
	checkpoint := ciReadCheckpoint(t, f.f.c, owner.ID)
	partial := false
	for _, upload := range checkpoint.Uploads {
		if upload.Started && !upload.Complete && upload.Token != "" && upload.CreateURL != "" {
			partial = true
		}
	}
	if !partial || checkpoint.CreateAcknowledged || f.creates.Load() != 0 {
		t.Fatal("fixture did not retain the actual incomplete owned PUT and unknown input effects")
	}
	starts, puts := f.starts.Load(), f.puts.Load()
	if _, err = f.f.c.AdvanceKaggleCPUSession(context.Background(), f.setup, nil); err != ErrManagedUnavailable {
		t.Fatal("retired incomplete input was scheduled again", err)
	}
	if f.starts.Load() != starts || f.puts.Load() != puts || f.creates.Load() != 0 || f.saves.Load() != 0 || string(encoded(ciReadCheckpoint(t, f.f.c, owner.ID))) != string(encoded(checkpoint)) {
		t.Fatal("retirement repeated or erased protected partial input effects")
	}
}
func cueAdvance(t *testing.T, f *ciFixture) (ManagedSession, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	for {
		owner, err := f.f.c.AdvanceKaggleCPUSession(ctx, f.setup, nil)
		if err != ErrManagedUnavailable {
			return owner, err
		}
		select {
		case <-ctx.Done():
			t.Fatal("normal managed due operation unavailable", ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}
func cuePreparedClaim(t *testing.T, f *ciFixture) ManagedSession {
	t.Helper()
	owner, err := cueAdvance(t, f)
	if err != nil || owner.Phase != ManagedStaged {
		t.Fatal("original input not staged", owner, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var claim ManagedSession
	for {
		var action string
		claim, action, err = f.f.c.managedClaimOwner(ctx, fixedCPUPlannedKind, owner.ID)
		if err == nil {
			if action != "submit" {
				t.Fatal("not original submit claim", action)
			}
			break
		}
		if err != ErrManagedUnavailable {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	cfg, err := f.setup(ctx, claim, f.plan, nil)
	if err != nil || cfg.Source.Text == "" {
		t.Fatal("no original deferred source", err)
	}
	artifact := contracts.Artifact{Digest: cfg.Source.SHA256, Size: int64(len(cfg.Source.Text)), MediaType: "text/x-python"}
	if err = f.f.c.PublishArtifact(ctx, artifact.Digest, artifact.Size, "", bytes.NewReader([]byte(cfg.Source.Text))); err != nil {
		t.Fatal(err)
	}
	if err = f.f.c.pinManagedCPUSource(ctx, claim, artifact); err != nil {
		t.Fatal(err)
	}
	claim, err = f.f.c.ManagedSession(ctx, owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	return claim
}
func cuePast(t *testing.T, stop time.Time) {
	t.Helper()
	timer := time.NewTimer(time.Until(stop) + 10*time.Millisecond)
	defer timer.Stop()
	<-timer.C
}
func TestCPUUnsubmittedExpiryMarkerRechecksDeadlineAndFinishCannotResurrectOwner(t *testing.T) {
	f, stop := cueFixture(t, "marker")
	claim := cuePreparedClaim(t, f)
	tx, err := f.f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	_, expired, err := cpuUnsubmittedExpiryPlan(tx, claim)
	tx.Rollback()
	if err != nil || expired {
		t.Fatal("fixture must be ready/pinned BEFORE original bound", err)
	}
	source := *claim.PreparedSource
	checkpoint := ciReadCheckpoint(t, f.f.c, claim.ID)
	cuePast(t, stop)
	if err = f.f.c.markCPUSubmitIntent(context.Background(), claim); err != errCPUUnsubmittedExpired {
		t.Fatal("marker boundary did not atomically prove/refund before intent", err)
	}
	owner, err := f.f.c.managedFinish(context.Background(), claim, nil, nil)
	if err != nil || owner.Phase != ManagedClosed || owner.ClosureReason != cpuUnsubmittedStartExpired || owner.PreparedSource == nil || *owner.PreparedSource != source || owner.ActiveInstance != "" || f.saves.Load() != 0 {
		t.Fatal("caller stale finish resurrected retired owner/source", owner, err)
	}
	if err = f.f.c.markCPUSubmitIntent(context.Background(), claim); !errors.Is(err, ErrManagedInvalid) {
		t.Fatal("old claim reused after retirement", err)
	}
	if string(encoded(checkpoint)) != string(encoded(ciReadCheckpoint(t, f.f.c, claim.ID))) {
		t.Fatal("marker retirement changed original private capability/checkpoint")
	}
	for _, m := range f.env.Bundle.Members {
		s, err := f.f.c.UnitStatus(context.Background(), m.Work.Assignment.RunID, m.Work.Units[0].UnitID)
		if err != nil || s.AttemptsUsed != 0 || len(s.Owners) != 0 || s.DataLoss {
			t.Fatal("repeated marker refunded or lost wrong unit", s, err)
		}
	}
}
func TestCPUUnsubmittedExpiryMarkerMemberSQLFaultRollsBackAndNormalRestartRetiresBeforeIO(t *testing.T) {
	f, stop := cueFixture(t, "marker-fault")
	claim := cuePreparedClaim(t, f)
	target := f.env.Bundle.Members[1].Work.Assignment.AssignmentID
	if _, err := f.f.c.db.Exec("CREATE TRIGGER fail_expiry_member BEFORE DELETE ON owners WHEN OLD.assignment_id='" + target + "' BEGIN SELECT RAISE(ABORT,'controlled expiry member fault'); END"); err != nil {
		t.Fatal(err)
	}
	cuePast(t, stop)
	if err := f.f.c.markCPUSubmitIntent(context.Background(), claim); err == nil {
		t.Fatal("marker SQL fault hidden")
	}
	var proofs int
	if err := f.f.c.db.QueryRow("SELECT count(*) FROM terminal_evidence").Scan(&proofs); err != nil || proofs != 0 {
		t.Fatal("partial marker proof committed", proofs, err)
	}
	for _, m := range f.env.Bundle.Members {
		s, err := f.f.c.UnitStatus(context.Background(), m.Work.Assignment.RunID, m.Work.Units[0].UnitID)
		if err != nil || s.AttemptsUsed != 1 || len(s.Owners) != 1 {
			t.Fatal("partial marker charge/owner release", s, err)
		}
	}
	held, err := f.f.c.ManagedSession(context.Background(), claim.ID)
	if err != nil || held.Phase != ManagedStaged || !held.SlotHeld || held.PreparedSource == nil || *held.PreparedSource != *claim.PreparedSource || f.saves.Load() != 0 {
		t.Fatal("marker rollback lost original source/authority", held, err)
	}
	if _, err = f.f.c.db.Exec("DROP TRIGGER fail_expiry_member"); err != nil {
		t.Fatal(err)
	}
	if err = f.f.c.Close(); err != nil {
		t.Fatal(err)
	}
	f.f.c = ingressOpen(t, f.f.cfg)
	var callbacks, opens atomic.Int64
	f.f.c.store.TestObserveOpen = func(string) { opens.Add(1) }
	owner, err := f.f.c.AdvanceKaggleCPUSession(context.Background(), func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		callbacks.Add(1)
		return kaggle.CPUHTTPConfig{}, errors.New("expired recovery must not rebuild provider")
	}, nil)
	if err != nil || owner.Phase != ManagedClosed || owner.ClosureReason != cpuUnsubmittedStartExpired || owner.SlotHeld || callbacks.Load() != 0 || opens.Load() != 0 || f.saves.Load() != 0 {
		t.Fatal("normal restart did not retire before all old IO", owner, err, callbacks.Load(), opens.Load())
	}
}
func TestCPUUnsubmittedExpiryContradictionsStayHeld(t *testing.T) {
	for _, kind := range []string{"receipt", "grant", "report", "candidate", "final", "candidate-execution", "verified-execution", "stale", "foreign-instance", "foreign-bundle", "changed-source", "legacy-unresolved"} {
		t.Run(kind, func(t *testing.T) {
			f, stop := cueFixture(t, "contradiction")
			claim := cuePreparedClaim(t, f)
			a := f.env.Bundle.Members[0].Work.Assignment
			switch kind {
			case "receipt":
				if _, err := f.f.c.db.Exec("UPDATE assignments SET receipt=1 WHERE id=?", a.AssignmentID); err != nil {
					t.Fatal(err)
				}
			case "grant":
				if _, err := f.f.c.db.Exec("INSERT INTO assignment_controls VALUES(?,1,?,0,1)", a.AssignmentID, a.TerminateAt.Format(time.RFC3339Nano)); err != nil {
					t.Fatal(err)
				}
			case "report":
				if _, err := f.f.c.db.Exec("INSERT INTO execution_reports VALUES(?,'uncertain',?)", a.AssignmentID, encoded(contracts.ReconcileRequest{Receipt: finiteReceipt(*a, "report"), Revision: 1})); err != nil {
					t.Fatal(err)
				}
			case "candidate":
				candidate, _ := singleCandidate(*a, f.env.Bundle.Members[0].Work.Units[0])
				digest, _ := contracts.Digest(candidate)
				if _, err := f.f.c.db.Exec("INSERT INTO candidates(digest,run_id,unit_id,assignment_id,manifest,output_digest,state) VALUES(?,?,?,?,?,'controlled','pending')", digest, a.RunID, a.Units[0].UnitID, a.AssignmentID, encoded(candidate)); err != nil {
					t.Fatal(err)
				}
			case "final":
				if _, err := f.f.c.db.Exec("UPDATE assignments SET final=? WHERE id=?", encoded(contracts.FinalReport{Receipt: finiteReceipt(*a, "final")}), a.AssignmentID); err != nil {
					t.Fatal(err)
				}
			case "candidate-execution", "verified-execution", "legacy-unresolved":
				tx, err := f.f.c.db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				owner, err := managedLoad(tx, claim.ID)
				if err != nil {
					tx.Rollback()
					t.Fatal(err)
				}
				ref := kaggle.Ref{Owner: "owner", Slug: "private-managed", Version: 7, Private: true}
				if kind == "candidate-execution" {
					owner.CandidateExecution = &ref
				} else if kind == "verified-execution" {
					owner.Execution = &ref
				} else {
					owner.Phase = ManagedUnresolved
					owner.ActiveInstance = ""
				}
				if err = managedSave(tx, owner); err != nil {
					tx.Rollback()
					t.Fatal(err)
				}
				if err = tx.Commit(); err != nil {
					t.Fatal(err)
				}
			case "stale":
				claim.OperationRevision--
			case "foreign-instance":
				claim.ActiveInstance = "other-instance"
			case "foreign-bundle":
				claim.BundleDigest = contracts.Hash([]byte("foreign"))
			case "changed-source":
				ref := *claim.PreparedSource
				ref.Digest = contracts.Hash([]byte("different source"))
				claim.PreparedSource = &ref
			}
			cuePast(t, stop)
			if kind == "legacy-unresolved" {
				if _, err := f.f.c.AdvanceKaggleCPUSession(context.Background(), f.setup, nil); err != ErrManagedUnavailable {
					t.Fatal("legacy unknown history adopted as no-submit", err)
				}
			} else {
				if err := f.f.c.markCPUSubmitIntent(context.Background(), claim); !errors.Is(err, ErrManagedInvalid) {
					t.Fatal("contradiction granted no-submit retirement/intent", err)
				}
			}
			current, err := f.f.c.ManagedSession(context.Background(), f.owner.ID)
			if err != nil || current.Phase == ManagedClosed || current.ClosureReason != "" || !current.SlotHeld || f.saves.Load() != 0 {
				t.Fatal("contradiction released original execution authority", current, err)
			}
			var proofs int
			if err = f.f.c.db.QueryRow("SELECT count(*) FROM terminal_evidence").Scan(&proofs); err != nil || proofs != 0 {
				t.Fatal("contradiction fabricated no-submit terminal evidence", proofs, err)
			}
			for _, m := range f.env.Bundle.Members {
				var used int
				if err = f.f.c.db.QueryRow("SELECT attempts FROM unit_attempts WHERE run_id=? AND unit_id=?", m.Work.Assignment.RunID, m.Work.Units[0].UnitID).Scan(&used); err != nil || used != 1 {
					t.Fatal("contradiction refunded original charge", used, err)
				}
			}
		})
	}
}

func TestCPUUnsubmittedExpiryReadyAfterStartBoundRetiresAndFreshPublicPlanContinues(t *testing.T) {
	f, stop := cueFixture(t, "ready")
	owner, err := cueAdvance(t, f)
	if err != nil || owner.Phase != ManagedClosed || owner.ClosureReason != "cpu_unsubmitted_start_expired" || owner.SlotHeld || owner.ExecutionTerminal || owner.CollectionComplete || owner.Input == nil {
		t.Fatal("positive READY after original start bound did not retire only unsubmitted execution", owner, err)
	}
	if time.Now().Before(stop) || f.saves.Load() != 0 || f.starts.Load() == 0 || f.puts.Load() == 0 || f.creates.Load() != 1 {
		t.Fatal("not the actual delayed ready/no Save path")
	}
	originalCheckpoint := ciReadCheckpoint(t, f.f.c, owner.ID)
	if !originalCheckpoint.CreateAcknowledged {
		t.Fatal("retirement erased original acknowledged input effects")
	}
	var owners, finals, proofs int
	if err = f.f.c.db.QueryRow("SELECT count(*) FROM owners").Scan(&owners); err != nil {
		t.Fatal(err)
	}
	if err = f.f.c.db.QueryRow("SELECT count(*) FROM assignments WHERE final IS NOT NULL").Scan(&finals); err != nil {
		t.Fatal(err)
	}
	if err = f.f.c.db.QueryRow("SELECT count(*) FROM terminal_evidence WHERE reconciled=1 AND json_extract(manifest,'$.kind')='cpu_unsubmitted_start_expired'").Scan(&proofs); err != nil {
		t.Fatal(err)
	}
	if owners != 0 || finals != 0 || proofs != len(f.env.Bundle.Members) {
		t.Fatal("retirement fabricated SDK finals or retained reservations", owners, finals, proofs)
	}
	for _, member := range f.env.Bundle.Members {
		status, e := f.f.c.UnitStatus(context.Background(), member.Work.Assignment.RunID, member.Work.Units[0].UnitID)
		if e != nil || status.AttemptsUsed != 0 || status.DataLoss {
			t.Fatal("unsubmitted exact reservation not refunded", status, e)
		}
	}
	// Request-cache replay returns original rights, never new windows/source.
	cached, err := f.f.c.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, f.f.request)
	if err != nil || cached.ID != owner.ID {
		t.Fatal("old request resurrected/new identity", err)
	}
	if _, err = f.f.c.AdvanceKaggleCPUSession(context.Background(), f.setup, nil); err != ErrManagedUnavailable {
		t.Fatal("retired owner redispatched", err)
	}
	fresh := f.f.request
	fresh.RequestID = "fresh-after-expiry"
	fresh.BundleID = "fresh-after-expiry"
	fresh.StopNewUnitsAt = time.Now().UTC().Add(time.Minute)
	fresh.TerminateAt = fresh.StopNewUnitsAt.Add(time.Minute)
	fresh.HandoffDeadline = fresh.TerminateAt.Add(time.Minute)
	next, err := f.f.c.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, fresh)
	if err != nil || next.ID == owner.ID {
		t.Fatal("normal one-slot fresh planning remained wedged", next, err)
	}
	if got := ciReadCheckpoint(t, f.f.c, owner.ID); string(encoded(got)) != string(encoded(originalCheckpoint)) {
		t.Fatal("new plan rewrote original capability checkpoint")
	}
	for _, member := range f.env.Bundle.Members {
		status, e := f.f.c.UnitStatus(context.Background(), member.Work.Assignment.RunID, member.Work.Units[0].UnitID)
		if e != nil || status.AttemptsUsed != 1 || len(status.Owners) != 1 {
			t.Fatal("fresh plan did not own separate charged assignment", status, e)
		}
	}
}

// P's pressure/quiescence reports are supplied synthetic worker evidence, not
// an actual OOM or CPU application run. Its wrong result is checked by the real
// native synthetic validator. No ownership/window/acceptance rows are edited.
func ScenarioCPUUnsubmittedExpiryRefundDoesNotHidePriorTypedRejectedRetryAuthority(t *testing.T, constructors HTTPConstructors) {
	f := setup(t, constructors)
	f.stopValidation()
	ctx := context.Background()
	s := oneSubmission("refunded-resource-history")
	if err := f.operator.Do(ctx, "POST", "/v1/runs", s, nil); err != nil {
		t.Fatal(err)
	}
	p := *nextResourceWork(t, f, "history-P").Assignment
	candidate, _ := singleCandidate(p, s.Units[0])
	data := encoded(synthetic.Result{UnitID: candidate.UnitID, SpecDigest: candidate.SpecDigest, Value: "wrong"})
	candidate.Files[0].Artifact.Digest = contracts.Hash(data)
	candidate.Files[0].Artifact.Size = int64(len(data))
	allocationDigest, _ := contracts.Digest(p.Allocation)
	cause := contracts.ResourceStop{Receipt: finiteReceipt(p, "P-typed-stop"), AllocationDigest: allocationDigest, Phase: "unit", UnitID: candidate.UnitID, GrantIndex: 1, Kind: "memory_limit", Source: "synthetic_test_event", EvidenceReference: "controlled P unit pressure", KnownInadequateLimit: p.Allocation.Resources.MemoryBytes, ConfirmedMinimum: contracts.ResourceVector{MemoryBytes: 256 << 20}}
	if err := f.worker.Do(ctx, "POST", "/v1/resource-stop", cause, nil); err != nil {
		t.Fatal(err)
	}
	artifact := candidate.Files[0].Artifact
	if err := f.worker.Publish(ctx, artifact.Digest, artifact.Size, p.AssignmentID, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if err := f.worker.Do(ctx, "POST", "/v1/candidate", contracts.CandidateReport{Receipt: finiteReceipt(p, "P-wrong-raw"), Candidate: candidate}, nil); err != nil {
		t.Fatal(err)
	}
	if err := f.c.validateNext(ctx); err != nil {
		t.Fatal(err)
	}
	var verdictState string
	if err := f.c.db.QueryRow("SELECT state FROM candidates WHERE assignment_id=?", p.AssignmentID).Scan(&verdictState); err != nil || verdictState != "rejected" {
		t.Fatal("real native validator did not reject P's wrong result", verdictState, err)
	}
	if err := f.worker.Do(ctx, "POST", "/v1/final", contracts.FinalReport{Receipt: finiteReceipt(p, "P-interrupted-final"), Interrupted: []string{candidate.UnitID}}, nil); err != nil {
		t.Fatal(err)
	}
	var policy contracts.ResourcePolicy
	if err := json.Unmarshal(encoded(f.cfg.ResourcePolicy), &policy); err != nil {
		t.Fatal(err)
	}
	policy.Revision++
	policy.Hosts = append(policy.Hosts, contracts.HostApproval{HostID: "history-cpu-budget", Limits: contracts.ResourceVector{CPUMilli: 800, MemoryBytes: 512 << 20, SpoolBytes: 64 << 20}, Baseline: contracts.ResourceVector{CPUMilli: 125, MemoryBytes: 64 << 20, SpoolBytes: 8 << 20}, MaxAssignments: 4})
	ingressPolicyChange(t, f.c, policy)
	binary := []byte("inert supplied Linux runtime metadata; never executed")
	executable := contracts.Artifact{Digest: contracts.Hash(binary), Size: int64(len(binary)), MediaType: "application/octet-stream"}
	if err := f.c.PublishArtifact(ctx, executable.Digest, executable.Size, "", bytes.NewReader(binary)); err != nil {
		t.Fatal(err)
	}
	profile := contracts.KaggleCPUProfile{SchemaVersion: 1, ID: "history-cpu", Revision: 1, Capacity: contracts.ResourceVector{CPUMilli: 4000, MemoryBytes: 2 << 30, SpoolBytes: 256 << 20}, MaxSessionSeconds: 3600, GOARCH: "amd64", ISABaseline: "v1"}
	runtime := contracts.FiniteRuntimeRef{Runtime: f.cfg.Runtime, GOOS: "linux", GOARCH: "amd64", ISABaseline: "v1", Executable: executable}
	if err := f.c.ConfigureKaggleCPUPlanning(ctx, profile, "history-cpu-budget", []contracts.FiniteRuntimeRef{runtime}); err != nil {
		t.Fatal(err)
	}
	request := contracts.StandingCPUPlanRequest{SchemaVersion: 1, ServiceID: "refunded-history", Ordinal: 1, ConfigurationDigest: contracts.Hash([]byte("frozen history configuration")), MemberLimit: 1, StopAfterMillis: 200, TerminateAfterMillis: 3200, HandoffAfterMillis: 7200}
	config := ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}
	var a ManagedSession
	var err error
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	for {
		a, err = f.c.IssueStandingKaggleCPU(ctx, config, request)
		if err == nil {
			break
		}
		if !errors.Is(err, ErrFiniteUnavailable) {
			t.Fatal("P typed retry failed before any refund", err)
		}
		select {
		case <-deadline.C:
			t.Fatal("original typed retry never admitted A", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	original, err := f.c.FiniteBundle(ctx, a.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	allocation := original.Bundle.Members[0].Work.Assignment
	if allocation.Allocation.Resources.MemoryBytes != 256<<20 || allocation.Units[0] != p.Units[0] {
		t.Fatal("P typed cause did not admit sufficient immutable CPU retry A")
	}
	cuePast(t, allocation.StopNewUnitsAt)
	retired, err := f.c.AdvanceStandingKaggleCPUSession(ctx, request.ServiceID, func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		t.Fatal("expired A must never construct provider or submit")
		return kaggle.CPUHTTPConfig{}, nil
	})
	if err != nil || retired.ID != a.ID || retired.Phase != ManagedClosed || retired.ClosureReason != cpuUnsubmittedStartExpired {
		t.Fatal("normal pre-intent A recovery did not refund", retired, err)
	}
	status, err := f.c.UnitStatus(ctx, p.RunID, p.Units[0].UnitID)
	if err != nil || status.AttemptsUsed != 1 || len(status.Owners) != 0 || status.DataLoss {
		t.Fatal("refund did not preserve P's spent history", status, err)
	}
	if status.NextAttemptAfter == nil || strings.Contains(strings.Join(status.Blockers, ";"), "domain rejection:") {
		t.Fatal("inspection lost P typed retry authority after exact A refund", status)
	}
	request.Ordinal = 2
	e, err := f.c.IssueStandingKaggleCPU(ctx, config, request)
	if err != nil {
		t.Fatal("refunded no-submit A hid P's established same-attempt typed rejected retry authority", err)
	}
	replacement, err := f.c.FiniteBundle(ctx, e.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	eAssignment := replacement.Bundle.Members[0].Work.Assignment
	if eAssignment.Units[0] != p.Units[0] || eAssignment.Allocation.Resources.MemoryBytes != 256<<20 || eAssignment.AssignmentID == allocation.AssignmentID || !eAssignment.StopNewUnitsAt.After(allocation.StopNewUnitsAt) {
		t.Fatal("E changed immutable unit/allocation or reused expired rights")
	}
	status, err = f.c.UnitStatus(ctx, p.RunID, p.Units[0].UnitID)
	if err != nil || status.AttemptsUsed != 2 || len(status.Owners) != 1 || status.Owners[0].AssignmentID != eAssignment.AssignmentID || status.DataLoss {
		t.Fatal("E was not independently charged and owned after exact A refund", status, err)
	}
}

func TestCPUUnsubmittedExpiryLostSaveMarkerIsNeverRetiredOrResubmitted(t *testing.T) {
	f, stop := cueFixture(t, "lost-save")
	owner, err := cueAdvance(t, f)
	if err != nil || owner.Phase != ManagedStaged {
		t.Fatal("input did not stage before stop", owner, err)
	}
	owner, err = cueAdvance(t, f)
	if err == nil || owner.Phase != ManagedSubmitting || !owner.SlotHeld || owner.Execution != nil || owner.ClosureReason != "" || f.saves.Load() != 1 || time.Now().Before(stop) {
		t.Fatal("actual lost Save was not held", owner, err)
	}
	f.correlate.Store(0)
	_, err = cueAdvance(t, f)
	if err == nil {
		t.Fatal("unknown exact recovery unexpectedly resolved")
	}
	current, e := f.f.c.ManagedSession(context.Background(), owner.ID)
	if e != nil || current.Phase != ManagedSubmitting || !current.SlotHeld || current.ClosureReason != "" || f.saves.Load() != 1 {
		t.Fatal("old durable submit marker released/resent", current, e)
	}
	for _, member := range f.env.Bundle.Members {
		status, e := f.f.c.UnitStatus(context.Background(), member.Work.Assignment.RunID, member.Work.Units[0].UnitID)
		if e != nil || status.AttemptsUsed != 1 || len(status.Owners) != 1 {
			t.Fatal("uncertain Save charge lost", status, e)
		}
	}
	if !errors.Is(err, kaggle.ErrSubmissionUnresolved) {
		var remote *kaggle.CPUHTTPError
		if !errors.As(err, &remote) {
			t.Fatal("original unresolved remote cause lost", err)
		}
	}
}
