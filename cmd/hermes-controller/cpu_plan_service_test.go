package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controllerhttp"
	"hermes/internal/platform"
)

var cpsApproval = controller.ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}

func cpsRequest(suffix string) contracts.KaggleCPUPlanRequest {
	now := time.Now().UTC()
	return contracts.KaggleCPUPlanRequest{SchemaVersion: 1, RequestID: "plan-" + suffix, BundleID: "bundle-" + suffix, MemberLimit: 1, StopNewUnitsAt: now.Add(2 * time.Minute), TerminateAt: now.Add(3 * time.Minute), HandoffDeadline: now.Add(5 * time.Minute)}
}
func cpsConfig(t *testing.T, f *cmaFixture, request contracts.KaggleCPUPlanRequest) cpuServiceConfig {
	t.Helper()
	var cfg cpuServiceConfig
	if err := json.Unmarshal(encodedKPC(t, f.cfg), &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.OwnerID = ""
	cfg.PlanRequest = &request
	return cfg
}
func cpsFile(t *testing.T, cfg cpuServiceConfig) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "entry.json")
	cmsWrite(t, file, cfg)
	return file
}
func cpsClose(entries []*cpuServiceEntry) {
	for _, entry := range entries {
		entry.prepared.close()
	}
}
func cpsSubmit(t *testing.T, c *controller.Controller, run string, units int) {
	t.Helper()
	submission := contracts.Submission{SchemaVersion: 1, RequestID: run + "-submit", RunID: run}
	for i := 0; i < units; i++ {
		id := fmt.Sprintf("%s-unit-%d", run, i)
		u := contracts.Unit{SchemaVersion: 1, UnitID: id, SpecDigest: contracts.Hash([]byte(id)), Operation: "synthetic-v1", Runtime: "synthetic-v1", Validator: "synthetic-v1"}
		submission.Units = append(submission.Units, u)
		submission.Packages = append(submission.Packages, contracts.Package{SchemaVersion: 1, PackageID: id, Units: []contracts.UnitRef{{UnitID: id, SpecDigest: u.SpecDigest}}})
	}
	r := httptest.NewRequest("POST", "https://controller.invalid/v1/runs", bytes.NewReader(encodedKPC(t, submission)))
	cert := &x509.Certificate{Subject: pkix.Name{CommonName: "operator"}}
	r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}, VerifiedChains: [][]*x509.Certificate{{cert}}}
	w := httptest.NewRecorder()
	controllerhttp.Handler(c).ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatal("public synthetic submission failed", w.Code, w.Body.String())
	}
}

type cpsOperation struct {
	done   chan struct{}
	err    error
	cancel context.CancelFunc
	once   sync.Once
}

func cpsRun(t *testing.T, c *controller.Controller, entry *cpuServiceEntry) *cpsOperation {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	op := &cpsOperation{done: make(chan struct{}), cancel: cancel}
	go func() { op.err = entry.run(ctx, c); close(op.done) }()
	t.Cleanup(func() { op.stop(t) })
	return op
}
func (op *cpsOperation) stop(t *testing.T) {
	t.Helper()
	op.once.Do(func() {
		op.cancel()
		select {
		case <-op.done:
		case <-time.After(5 * time.Second):
			t.Error("CPU plan caller did not join")
			<-op.done
		}
		if !platform.IsPureCancellation(op.err) {
			t.Errorf("CPU plan caller exit: %v", op.err)
		}
	})
}
func cpsWait(t *testing.T, op *cpsOperation, condition func() bool) {
	t.Helper()
	cmsWait(t, func() bool {
		select {
		case <-op.done:
			t.Fatal("CPU plan caller exited before expected progress", op.err)
		default:
		}
		return condition()
	})
}

func TestCPUPlanServiceSchemaAndFiniteEntryBounds(t *testing.T) {
	f := cmaNew(t)
	cfg := cpsConfig(t, f, cpsRequest("schema"))
	for _, tc := range []struct {
		name   string
		change func(map[string]any)
	}{
		{"both-owner-plan", func(v map[string]any) { v["owner_id"] = f.owner.ID }},
		{"neither-owner-plan", func(v map[string]any) { v["plan_request"] = nil }},
		{"supplied-plan", func(v map[string]any) {
			profile, _ := contracts.Digest(f.plan.Bundle.Bundle.KaggleCPU.Profile)
			v["input_staging"] = nil
			v["input"] = map[string]any{"ref": map[string]any{"owner": "dataset-owner", "slug": "supplied", "version": 1, "private": true}, "bundle_digest": f.plan.Bundle.BundleDigest, "profile_digest": profile, "inventory": f.plan.Bundle.Bundle.Blobs}
		}},
		{"invalid-member", func(v map[string]any) { v["plan_request"].(map[string]any)["member_limit"] = 0 }},
		{"unknown-plan", func(v map[string]any) { v["plan_request"].(map[string]any)["max_sessions"] = 4 }},
		{"unknown-outer", func(v map[string]any) { v["plans"] = []any{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var body map[string]any
			if err := json.Unmarshal(encodedKPC(t, cfg), &body); err != nil {
				t.Fatal(err)
			}
			tc.change(body)
			file := filepath.Join(t.TempDir(), "bad.json")
			cmsWrite(t, file, body)
			if prepared, err := prepareCPUManagedService(file); err == nil {
				prepared.close()
				t.Fatal("invalid plan configuration accepted")
			}
		})
	}
	file := cpsFile(t, cfg)
	if entries, err := loadCPUManagedServices(context.Background(), f.c, []string{file}, nil); err == nil {
		cpsClose(entries)
		t.Fatal("plan mode restored/invented planning approval")
	}
	if service, err := loadCPUManagedService(context.Background(), f.c, file); err == nil {
		service.close()
		t.Fatal("old fixed-owner wrapper accepted plan without approval")
	}
	var flags []string
	for i := 0; i < 64; i++ {
		if err := appendCPUServiceFile(&flags, file); err != nil {
			t.Fatal(err)
		}
	}
	if err := appendCPUServiceFile(&flags, file); err == nil || len(flags) != 64 {
		t.Fatal("repeated flag bound did not hold")
	}
	if _, err := loadCPUManagedServices(context.Background(), nil, append(flags, file), nil); err == nil {
		t.Fatal("file-count bound did not precede IO/controller access")
	}
	for _, collision := range []string{"request", "bundle", "owner"} {
		t.Run("duplicate-"+collision, func(t *testing.T) {
			second := cpsConfig(t, f, cpsRequest("different"))
			switch collision {
			case "request":
				second.PlanRequest.RequestID = cfg.PlanRequest.RequestID
			case "bundle":
				second.PlanRequest.BundleID = cfg.PlanRequest.BundleID
			case "owner":
				second.OwnerID = cfg.PlanRequest.Identity().OwnerID
				second.PlanRequest = nil
			}
			if entries, err := loadCPUManagedServices(context.Background(), f.c, []string{file, cpsFile(t, second)}, &cpsApproval); err == nil {
				cpsClose(entries)
				t.Fatal("configured identity collision accepted")
			}
		})
	}
	if f.starts.Load()+f.creates.Load()+f.saves.Load() != 0 {
		t.Fatal("static validation dispatched provider work")
	}
}

func TestCPUPlanServiceWaitClassificationIsExact(t *testing.T) {
	for _, err := range []error{controller.ErrFiniteUnavailable, controller.ErrManagedUnavailable, controller.ErrControllerCapacity} {
		if !cpuPlanWaitError(err) {
			t.Fatal("direct rolled-back wait was fatal", err)
		}
		for _, hard := range []error{fmt.Errorf("wrapped: %w", err), errors.Join(err), errors.Join(err, sql.ErrTxDone), errors.Join(context.Canceled, err)} {
			if cpuPlanWaitError(hard) {
				t.Fatal("wrapped/mixed failure became an ordinary admission wait", hard)
			}
		}
	}
	for _, err := range []error{nil, sql.ErrTxDone, context.Canceled, controller.ErrFiniteInvalid} {
		if cpuPlanWaitError(err) {
			t.Fatal("hard/unknown failure became admission wait", err)
		}
	}
}

func TestCPUPlanServiceEmptyReadyWaitThenNormalSubmission(t *testing.T) {
	f := cmaNew(t)
	request := cpsRequest("late-ready")
	cfg := cpsConfig(t, f, request)
	entries, err := loadCPUManagedServices(context.Background(), f.c, []string{cpsFile(t, cfg)}, &cpsApproval)
	if err != nil {
		t.Fatal(err)
	}
	defer cpsClose(entries)
	if _, err = f.c.CreateKaggleCPUSession(context.Background(), cpsApproval, request); err != controller.ErrFiniteUnavailable {
		t.Fatal("fixture did not start with empty global ready pool", err)
	}
	op := cpsRun(t, f.c, entries[0])
	cpsSubmit(t, f.c, "late-ready-work", 1)
	// A mock handler counter precedes response consumption and the durable
	// owner checkpoint. Cancel only after the original input hint is persisted.
	cpsWait(t, op, func() bool {
		owner, err := f.c.ManagedSession(context.Background(), request.Identity().OwnerID)
		return f.metadata.Load() > 0 && err == nil && owner.Phase == controller.ManagedStaging && owner.Input != nil && owner.ActiveInstance == ""
	})
	op.stop(t)
	owner, err := f.c.ManagedSession(context.Background(), request.Identity().OwnerID)
	if err != nil || owner.Phase != controller.ManagedStaging || owner.Input == nil || owner.PreparedSource != nil {
		t.Fatal("normal plan caller did not enter original automatic staging", owner, err)
	}
	bundle, err := f.c.FiniteBundle(context.Background(), request.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	a := bundle.Bundle.Members[0].Work.Assignment
	if !a.StopNewUnitsAt.Equal(request.StopNewUnitsAt) || !a.TerminateAt.Equal(request.TerminateAt) || !a.HandoffDeadline.Equal(request.HandoffDeadline) || f.creates.Load() != 1 || f.saves.Load() != 0 {
		t.Fatal("caller renewed bounds or bypassed pending readiness")
	}
}

func TestCPUPlanServiceExpiredEntryIdlesAndHardSetupDoesNotWait(t *testing.T) {
	f := cmaNew(t)
	request := cpsRequest("expired")
	request.StopNewUnitsAt = time.Now().Add(-time.Second)
	entries, err := loadCPUManagedServices(context.Background(), f.c, []string{cpsFile(t, cpsConfig(t, f, request))}, &cpsApproval)
	if err != nil {
		t.Fatal("valid expired preparation should freeze and idle", err)
	}
	defer cpsClose(entries)
	op := cpsRun(t, f.c, entries[0])
	// Idle must stay owned until cancellation, not return nil and stop main.
	select {
	case <-op.done:
		t.Fatal("expired unissued entry returned instead of idling", op.err)
	case <-time.After(25 * time.Millisecond):
	}
	op.stop(t)
	if _, err = f.c.ManagedSession(context.Background(), request.Identity().OwnerID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("expired unissued entry created/adopted an owner", err)
	}
	bad := request
	bad.RequestID = "bad-expired"
	bad.BundleID = "bad-expired"
	bad.MemberLimit = 2
	if entries, err := loadCPUManagedServices(context.Background(), f.c, []string{cpsFile(t, cpsConfig(t, f, bad))}, &cpsApproval); err == nil {
		cpsClose(entries)
		t.Fatal("hard invalid member bound hidden by expired entry")
	}
}

func TestCPUPlanServiceCachedIssuedPastCutoffDoesNotRebase(t *testing.T) {
	f := cmaNew(t)
	cpsSubmit(t, f.c, "cached-short-work", 1)
	request := cpsRequest("cached-short")
	request.StopNewUnitsAt = time.Now().Add(time.Second)
	original, err := f.c.CreateKaggleCPUSession(context.Background(), cpsApproval, request)
	if err != nil {
		t.Fatal(err)
	}
	sealedBefore, err := f.c.FiniteBundle(context.Background(), request.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	originalBundle := encodedKPC(t, sealedBefore)
	entries, err := loadCPUManagedServices(context.Background(), f.c, []string{cpsFile(t, cpsConfig(t, f, request))}, &cpsApproval)
	if err != nil {
		t.Fatal(err)
	}
	defer cpsClose(entries)
	defer func() {
		if t.Failed() {
			owner, readErr := f.c.ManagedSession(context.Background(), original.ID)
			t.Logf("supplied fixture owner after failure: phase=%s closure=%s active=%t slot_held=%t execution=%t terminal=%t collection_complete=%t revision=%d metadata_error_type=%T", owner.Phase, owner.ClosureReason, owner.ActiveInstance != "", owner.SlotHeld, owner.Execution != nil, owner.ExecutionTerminal, owner.CollectionComplete, owner.OperationRevision, readErr)
		}
	}()
	timer := time.NewTimer(time.Until(request.StopNewUnitsAt))
	defer timer.Stop()
	<-timer.C
	op := cpsRun(t, f.c, entries[0])
	cpsWait(t, op, func() bool {
		owner, err := f.c.ManagedSession(context.Background(), original.ID)
		// Staging is only the committed claim-to-finish interval. An expired
		// cached owner must reach durable proven-no-submit retirement, not
		// remain in that transient phase or be mistaken for an unissued idle.
		return err == nil && owner.Phase == controller.ManagedClosed && owner.ClosureReason == "cpu_unsubmitted_start_expired" && owner.ActiveInstance == ""
	})
	op.stop(t)
	owner, err := f.c.ManagedSession(context.Background(), original.ID)
	if err != nil || owner.BundleDigest != original.BundleDigest || owner.Phase != controller.ManagedClosed || owner.ClosureReason != "cpu_unsubmitted_start_expired" || owner.ActiveInstance != "" || owner.SlotHeld || owner.Execution != nil || owner.ExecutionTerminal || owner.CollectionComplete {
		t.Fatal("cached issued request lost original identity or proven-no-submit retirement", err)
	}
	bundle, err := f.c.FiniteBundle(context.Background(), request.BundleID)
	if err != nil || !bytes.Equal(encodedKPC(t, bundle), originalBundle) || !bundle.Bundle.Members[0].Work.Assignment.StopNewUnitsAt.Equal(request.StopNewUnitsAt) || f.starts.Load()+f.creates.Load()+f.metadata.Load()+f.saves.Load() != 0 {
		t.Fatal("past-cutoff replay changed sealed clocks/bytes or dispatched provider work", err)
	}
}

func TestCPUPlanServiceTwoPreparedEntriesProgressIndependently(t *testing.T) {
	first, second := cmaNew(t), cmaNew(t)
	second.dataset.Slug = "second-automatic-input"
	second.cfg.InputStaging.Dataset = second.dataset
	second.cfg.HTTP.Slug = "second-planned-kernel"
	cpsSubmit(t, first.c, "two-entry-work", 2)
	r1, r2 := cpsRequest("first-independent"), cpsRequest("second-independent")
	files := []string{cpsFile(t, cpsConfig(t, first, r1)), cpsFile(t, cpsConfig(t, second, r2))}
	entries, err := loadCPUManagedServices(context.Background(), first.c, files, &cpsApproval)
	if err != nil {
		t.Fatal(err)
	}
	defer cpsClose(entries)
	op1, op2 := cpsRun(t, first.c, entries[0]), cpsRun(t, first.c, entries[1])
	// The handler counter precedes its response and the owner's checkpoint.
	// Wait for the durable progress asserted below before canceling either IO.
	cpsWait(t, op1, func() bool {
		if first.metadata.Load() == 0 || second.metadata.Load() == 0 {
			return false
		}
		for _, request := range []contracts.KaggleCPUPlanRequest{r1, r2} {
			owner, err := first.c.ManagedSession(context.Background(), request.Identity().OwnerID)
			if err != nil || owner.Input == nil {
				return false
			}
		}
		return true
	})
	op1.stop(t)
	op2.stop(t)
	for _, r := range []contracts.KaggleCPUPlanRequest{r1, r2} {
		owner, err := first.c.ManagedSession(context.Background(), r.Identity().OwnerID)
		if err != nil || owner.Input == nil || owner.PreparedSource != nil {
			t.Fatal("one pending entry starved the other", owner, err)
		}
	}
	if first.creates.Load() != 1 || second.creates.Load() != 1 || first.saves.Load() != 0 || second.saves.Load() != 0 {
		t.Fatal("entry progress bypassed pending readiness")
	}
}

func TestCPUPlanServiceCachedRequestRebindsCurrentPinAfterReopen(t *testing.T) {
	f := cmaNew(t)
	f.ready.Store(true)
	service, err := loadCPUManagedService(context.Background(), f.c, f.configFile)
	if err != nil {
		t.Fatal(err)
	}
	defer service.close()
	stop := cmaStartService(t, f.c, service)
	cmsWait(t, func() bool { return f.gets.Load() > 0 })
	stop()
	current, err := f.c.ManagedSession(context.Background(), f.owner.ID)
	if err != nil || current.PreparedSource == nil || current.CandidateExecution == nil {
		t.Fatal("fixture did not retain current source/version", current, err)
	}
	a := f.plan.Bundle.Bundle.Members[0].Work.Assignment
	request := contracts.KaggleCPUPlanRequest{SchemaVersion: 1, RequestID: "selected-plan", BundleID: f.owner.BundleID, MemberLimit: 1, StopNewUnitsAt: a.StopNewUnitsAt, TerminateAt: a.TerminateAt, HandoffDeadline: a.HandoffDeadline}
	cfg := cpsConfig(t, f, request)
	cfg.Bootstrap.DeploymentBudgetBytes = 1 // Opaque pin recovery, never regenerate.
	file := cpsFile(t, cfg)
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := controller.Open(f.controllerConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	entries, err := loadCPUManagedServices(context.Background(), reopened, []string{file}, &cpsApproval)
	if err != nil {
		t.Fatal(err)
	}
	defer cpsClose(entries)
	// Original issuance is already cached; no fresh planning approval is
	// restored on reopen. Its returned seal is stale, unlike ManagedSession.
	cached, err := reopened.CreateKaggleCPUSession(context.Background(), cpsApproval, request)
	if err != nil || cached.PreparedSource != nil || cached.Phase != controller.ManagedSealed {
		t.Fatal("fixture did not exercise cached sealed snapshot", cached, err)
	}
	beforeGets, beforeSaves, beforeCreates := f.gets.Load(), f.saves.Load(), f.creates.Load()
	op := cpsRun(t, reopened, entries[0])
	cpsWait(t, op, func() bool { return f.gets.Load() > beforeGets })
	op.stop(t)
	after, err := reopened.ManagedSession(context.Background(), current.ID)
	if err != nil || after.PreparedSource == nil || *after.PreparedSource != *current.PreparedSource || after.CandidateExecution == nil || *after.CandidateExecution != *current.CandidateExecution || after.BundleDigest != current.BundleDigest || f.saves.Load() != beforeSaves || f.creates.Load() != beforeCreates {
		t.Fatal("cached replay used stale phase/pin or duplicated effects", after, err)
	}
}

func TestCPUPlanServiceHeldCapWaitAndHardControls(t *testing.T) {
	f := cmaNew(t)
	cpsSubmit(t, f.c, "held-cap-positive-work", 1)
	request := cpsRequest("held-cap")
	approval := controller.ManagedConfig{MaxSessions: 2, WorkersPerSession: 1}
	entries, err := loadCPUManagedServices(context.Background(), f.c, []string{cpsFile(t, cpsConfig(t, f, request))}, &approval)
	if err != nil {
		t.Fatal(err)
	}
	defer cpsClose(entries)
	if _, err = f.c.CreateKaggleCPUSession(context.Background(), approval, request); err != controller.ErrManagedUnavailable {
		t.Fatal("held-cap fixture lacked positive work/cap wait", err)
	}
	op := cpsRun(t, f.c, entries[0])
	select {
	case <-op.done:
		t.Fatal("ordinary held cap stopped caller", op.err)
	case <-time.After(25 * time.Millisecond):
	}
	op.stop(t)
	if _, err = f.c.ManagedSession(context.Background(), request.Identity().OwnerID); !errors.Is(err, sql.ErrNoRows) || f.starts.Load() != 0 {
		t.Fatal("held capacity issued another owner/effect", err)
	}
	bad := request
	bad.RequestID = "hard-held-cap"
	bad.BundleID = "hard-held-cap"
	bad.MemberLimit = 2
	if entries, err := loadCPUManagedServices(context.Background(), f.c, []string{cpsFile(t, cpsConfig(t, f, bad))}, &approval); err == nil {
		cpsClose(entries)
		t.Fatal("hard invalid bound became held-cap wait")
	}
}

func TestCPUPlanServiceFreezesAllFilesAndTransportBeforeAnyCreate(t *testing.T) {
	f := cmaNew(t)
	cpsSubmit(t, f.c, "preflight-ready", 1)
	first, second := cpsRequest("preflight-first"), cpsRequest("preflight-second")
	good := cpsFile(t, cpsConfig(t, f, first))
	badCfg := cpsConfig(t, f, second)
	badCfg.HTTP.AuthorizationFile = filepath.Join(t.TempDir(), "missing-authorization.json")
	if entries, err := loadCPUManagedServices(context.Background(), f.c, []string{good, cpsFile(t, badCfg)}, &cpsApproval); err == nil {
		cpsClose(entries)
		t.Fatal("later bad auth did not block all preparation")
	}
	for _, r := range []contracts.KaggleCPUPlanRequest{first, second} {
		if _, err := f.c.ManagedSession(context.Background(), r.Identity().OwnerID); !errors.Is(err, sql.ErrNoRows) {
			t.Fatal("preparation created an owner", err)
		}
	}
	if f.starts.Load()+f.creates.Load() != 0 {
		t.Fatal("preparation contacted provider")
	}
	// A successfully prepared snapshot never rereads this file on Create/bind.
	entries, err := loadCPUManagedServices(context.Background(), f.c, []string{good}, &cpsApproval)
	if err != nil {
		t.Fatal(err)
	}
	defer cpsClose(entries)
	if err = os.WriteFile(f.cfg.HTTP.AuthorizationFile, []byte("changed-after-snapshot"), 0600); err != nil {
		t.Fatal(err)
	}
	op := cpsRun(t, f.c, entries[0])
	cpsWait(t, op, func() bool { return f.metadata.Load() > 0 })
	op.stop(t)
}

func TestCPUPlanServiceCachedBodyMismatchIsFatalAndOtherEntryJoins(t *testing.T) {
	f := cmaNew(t)
	request := cpsRequest("mismatched-cache")
	request.RequestID = "selected-plan"
	// Reuse an actual committed request ID with a different bundle/body.
	// This is hard idempotency failure, never empty-ready/capacity waiting.
	expired := cpsRequest("fatal-sibling-idle")
	expired.StopNewUnitsAt = time.Now().Add(-time.Second)
	entries, err := loadCPUManagedServices(context.Background(), f.c, []string{cpsFile(t, cpsConfig(t, f, request)), cpsFile(t, cpsConfig(t, f, expired))}, &cpsApproval)
	if err != nil {
		t.Fatal(err)
	}
	defer cpsClose(entries)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	idle := make(chan error, 1)
	go func() { idle <- entries[1].run(ctx, f.c) }()
	fatal := entries[0].run(ctx, f.c)
	cancel()
	var stopped error
	select {
	case stopped = <-idle:
	case <-time.After(5 * time.Second):
		t.Fatal("fatal sibling did not join idle plan caller")
	}
	if fatal == nil || platform.IsPureCancellation(fatal) || cpuPlanWaitError(fatal) || !platform.IsPureCancellation(stopped) || platform.IsPureCancellation(errors.Join(fatal, stopped)) {
		t.Fatal("fatal cache/body error was hidden beside shutdown", fatal, stopped)
	}
	if _, err = f.c.ManagedSession(context.Background(), request.Identity().OwnerID); !errors.Is(err, sql.ErrNoRows) || f.starts.Load() != 0 {
		t.Fatal("failed cached-body replay adopted new work/effects", err)
	}
}

func TestCPUPlanServiceMainRejectsServerTLSBeforeNewOwners(t *testing.T) {
	f := cmaNew(t)
	cpsSubmit(t, f.c, "bad-server-tls-ready", 1)
	request := cpsRequest("bad-server-tls")
	service := cpsFile(t, cpsConfig(t, f, request))
	planning := kpcConfig(f.plan.Bundle.Bundle.RuntimeRefs[0])
	planning.managed = cpsApproval
	planningFile := filepath.Join(t.TempDir(), "planning.json")
	if err := os.WriteFile(planningFile, kpcBytes(t, planning, nil), 0600); err != nil {
		t.Fatal(err)
	}
	policyFile := filepath.Join(t.TempDir(), "policy.json")
	cmsWrite(t, policyFile, f.controllerConfig.ResourcePolicy)
	badCert := filepath.Join(t.TempDir(), "bad.pem")
	if err := os.WriteFile(badCert, []byte("not a server certificate"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := f.c.Close(); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, executable, "-test.run=^TestFiniteMainEntryHelper$", "--", "--finite-main-helper", "--root", f.controllerConfig.Root, "--listen", "127.0.0.1:0", "--resource-policy", policyFile, "--ca", f.cfg.HTTP.CAFile, "--cert", badCert, "--key", badCert, "--validator", executable, "--kaggle-cpu-planning-config", planningFile, "--kaggle-cpu-service-config", service)
	if output, err := command.CombinedOutput(); err == nil {
		t.Fatalf("invalid TLS server unexpectedly started: %s", output)
	}
	reopened, err := controller.Open(f.controllerConfig)
	if err != nil {
		t.Fatal("failed startup retained root", err)
	}
	defer reopened.Close()
	if _, err = reopened.ManagedSession(context.Background(), request.Identity().OwnerID); !errors.Is(err, sql.ErrNoRows) || f.starts.Load()+f.creates.Load() != 0 {
		t.Fatal("invalid server TLS admitted plan/provider effects", err)
	}
}

func TestCPUPlanServiceMainRepeatedFilesJoinOnSignal(t *testing.T) {
	f := cmaNew(t)
	cpsSubmit(t, f.c, "signal-ready", 1)
	request := cpsRequest("signal-plan")
	file := cpsFile(t, cpsConfig(t, f, request))
	planning := kpcConfig(f.plan.Bundle.Bundle.RuntimeRefs[0])
	planning.managed = cpsApproval
	planningFile := filepath.Join(t.TempDir(), "planning.json")
	if err := os.WriteFile(planningFile, kpcBytes(t, planning, nil), 0600); err != nil {
		t.Fatal(err)
	}
	policyFile := filepath.Join(t.TempDir(), "policy.json")
	cmsWrite(t, policyFile, f.controllerConfig.ResourcePolicy)
	pair := f.provider.TLS.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	keyFile := filepath.Join(t.TempDir(), "synthetic-server-key.pem")
	if err = os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0600); err != nil {
		t.Fatal(err)
	}
	// A second entry is valid but expired; it must idle, not stop the active one.
	expired := cpsRequest("signal-expired")
	expired.StopNewUnitsAt = time.Now().Add(-time.Second)
	second := cpsFile(t, cpsConfig(t, f, expired))
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(executable, "-test.run=^TestFiniteMainEntryHelper$", "--", "--finite-main-helper", "--root", f.controllerConfig.Root, "--listen", "127.0.0.1:0", "--resource-policy", policyFile, "--ca", f.cfg.HTTP.CAFile, "--cert", f.cfg.HTTP.CAFile, "--key", keyFile, "--validator", executable, "--kaggle-cpu-planning-config", planningFile, "--kaggle-cpu-service-config", file, "--kaggle-cpu-service-config", second)
	var output bytes.Buffer
	command.Stdout = &output
	command.Stderr = &output
	if err = command.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()
	var once sync.Once
	var waitErr error
	stop := func() {
		once.Do(func() {
			command.Process.Signal(syscall.SIGTERM)
			select {
			case waitErr = <-done:
			case <-time.After(8 * time.Second):
				command.Process.Kill()
				waitErr = <-done
				t.Error("main did not join finite plan entries")
			}
		})
	}
	t.Cleanup(stop)
	cmsWait(t, func() bool { return f.metadata.Load() > 0 })
	stop()
	if waitErr != nil {
		t.Fatalf("main plan-entry stop failed: %v %s", waitErr, output.String())
	}
	reopened, err := controller.Open(f.controllerConfig)
	if err != nil {
		t.Fatal("main did not release root after joining", err)
	}
	defer reopened.Close()
	owner, err := reopened.ManagedSession(context.Background(), request.Identity().OwnerID)
	if err != nil || owner.ActiveInstance != "" || owner.PreparedSource != nil {
		t.Fatal("main failed to finish original owned staging metadata", owner, err)
	}
	if _, err = reopened.ManagedSession(context.Background(), expired.Identity().OwnerID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("expired idle entry acquired an owner", err)
	}
}
