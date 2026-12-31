package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
	"hermes/internal/controllerhttp"
	"hermes/internal/platform"
)

const cmsFakeAuthorization = "Bearer fake-supplied-service-only"

type cmsFixture struct {
	c                *controller.Controller
	controllerConfig controller.Config
	owner, other     controller.ManagedSession
	plan             kaggle.StagePlan
	cfg              cpuServiceConfig
	configFile       string
	provider         *httptest.Server
	calls            *atomic.Int64
}

func cmsWrite(t *testing.T, file string, value any) {
	t.Helper()
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(file, b, 0600); err != nil {
		t.Fatal(err)
	}
}
func cmsNew(t *testing.T) *cmsFixture {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	v := contracts.ResourceVector{CPUMilli: 1000, MemoryBytes: 256 << 20, SpoolBytes: 64 << 20}
	// Even inert/no-input work materializes package/unit metadata. Explicitly
	// budget that fixture demand rather than relying on the former one-byte gap.
	p := &contracts.ResourcePolicy{SchemaVersion: 1, Revision: 1, ControllerHostID: "controller", Hosts: []contracts.HostApproval{{HostID: "controller", Limits: v, Baseline: contracts.ResourceVector{SpoolBytes: 8 << 20}, MaxAssignments: 1}}, Profiles: []contracts.ResourceProfile{{ID: "synthetic-local", Conservative: true, Allocation: contracts.Allocation{Resources: contracts.ResourceVector{CPUMilli: 1, MemoryBytes: 1, SpoolBytes: 8 << 10}}}}, TransferSlots: 1, ValidatorSlots: 1, TransferReservation: contracts.ResourceVector{SpoolBytes: 1 << 20}, ValidatorReservation: contracts.ResourceVector{CPUMilli: 1, SpoolBytes: 1 << 20}}
	cc := controller.Config{Root: filepath.Join(root, "controller"), Workers: []string{"worker"}, ResourcePolicy: p, Runtime: "synthetic-v1", Validator: "synthetic-v1", Profile: "synthetic-local", ValidatorArgv: []string{exe}, MaxArtifactBytes: 1 << 20}
	c, err := controller.Open(cc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	data := []byte("inert supplied Linux runtime metadata, never executed")
	artifact := contracts.Artifact{Digest: contracts.Hash(data), Size: int64(len(data)), MediaType: "application/octet-stream"}
	if err = c.PublishArtifact(ctx, artifact.Digest, artifact.Size, "", bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	ref := contracts.FiniteRuntimeRef{Runtime: "synthetic-v1", GOOS: "linux", GOARCH: "amd64", ISABaseline: "v1", Executable: artifact}
	planning := kpcConfig(ref)
	if err = c.ConfigureKaggleCPUPlanning(ctx, planning.profile, "controller", planning.runtimes); err != nil {
		t.Fatal(err)
	}
	units := []contracts.Unit{}
	packages := []contracts.Package{}
	for _, id := range []string{"selected-unit", "untouched-unit"} {
		u := contracts.Unit{SchemaVersion: 1, UnitID: id, SpecDigest: contracts.Hash([]byte(id)), Operation: "synthetic-v1", Runtime: "synthetic-v1", Validator: "synthetic-v1"}
		units = append(units, u)
		packages = append(packages, contracts.Package{SchemaVersion: 1, PackageID: id, Units: []contracts.UnitRef{{UnitID: id, SpecDigest: u.SpecDigest}}})
	}
	submission := contracts.Submission{SchemaVersion: 1, RequestID: "supplied-submit", RunID: "supplied-run", Units: units, Packages: packages}
	req := httptest.NewRequest("POST", "https://controller.invalid/v1/runs", bytes.NewReader(encodedKPC(t, submission)))
	cert := &x509.Certificate{Subject: pkix.Name{CommonName: "operator"}}
	req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}, VerifiedChains: [][]*x509.Certificate{{cert}}}
	result := httptest.NewRecorder()
	controllerhttp.Handler(c).ServeHTTP(result, req)
	if result.Code != http.StatusOK {
		t.Fatalf("synthetic submit: %d %s", result.Code, result.Body.String())
	}
	now := time.Now().UTC()
	request := controller.KaggleCPUPlanRequest{SchemaVersion: 1, RequestID: "selected-plan", BundleID: "selected-bundle", MemberLimit: 1, StopNewUnitsAt: now.Add(10 * time.Minute), TerminateAt: now.Add(15 * time.Minute), HandoffDeadline: now.Add(20 * time.Minute)}
	owner, err := c.CreateKaggleCPUSession(ctx, planning.managed, request)
	if err != nil {
		t.Fatal(err)
	}
	request.RequestID = "other-plan"
	request.BundleID = "other-bundle"
	other, err := c.CreateKaggleCPUSession(ctx, planning.managed, request)
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := c.FiniteBundle(ctx, owner.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	calls := &atomic.Int64{}
	provider := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != cmsFakeAuthorization {
			http.Error(w, "fake auth required", 403)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/SaveKernel") {
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"ref":"notebook-owner/supplied-kernel","versionNumber":7,"kernelId":99}`)
			return
		}
		http.Error(w, "fake correlation unavailable", 503)
	}))
	t.Cleanup(provider.Close)
	caFile := filepath.Join(root, "provider-ca.pem")
	if err = os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.Certificate().Raw}), 0644); err != nil {
		t.Fatal(err)
	}
	secretFile := filepath.Join(root, "authorization.json")
	cmsWrite(t, secretFile, map[string]any{"schema_version": 1, "authorization": cmsFakeAuthorization})
	profileDigest, _ := contracts.Digest(envelope.Bundle.KaggleCPU.Profile)
	internet := false
	agentData := []byte("separately supplied inert agent metadata; never executed")
	cfg := cpuServiceConfig{
		SchemaVersion: 1, OwnerID: owner.ID, IntervalMillis: 10,
		HTTP: &cpuServiceHTTP{
			Origin: provider.URL, Owner: "notebook-owner", Slug: "supplied-kernel",
			CAFile: caFile, AuthorizationFile: secretFile, TimeoutMillis: 2000,
			DownloadOrigins: []string{}, MaxSourceBytes: 1 << 20, MaxOutputBytes: 1 << 20, Internet: &internet,
		},
		Input: &cpuServiceInput{
			Ref:          kaggle.Ref{Owner: "dataset-owner", Slug: "supplied-private-input", Version: 3, Private: true},
			BundleDigest: envelope.BundleDigest, ProfileDigest: profileDigest, Inventory: envelope.Bundle.Blobs,
		},
		Bootstrap: &cpuServiceBootstrap{
			InputRoot: "/input", AgentPath: "/input/agent",
			AgentArtifact: contracts.Artifact{Digest: contracts.Hash(agentData), Size: int64(len(agentData)), MediaType: "application/octet-stream"},
			AgentVersion:  "inert-fixture", Runtimes: []agent.FiniteRuntimeBinding{{Reference: ref, Argv: []string{"/input/runtime"}}},
			PrivateRoot: "/private", SavedWorkingRoot: "/working", PublicationRoot: "/working/compact",
			MetadataDirectory: "/metadata", DeploymentBudgetBytes: 1 << 20, MaxArtifactBytes: 1 << 20,
		},
	}
	file := filepath.Join(root, "service.json")
	cmsWrite(t, file, cfg)
	return &cmsFixture{c, cc, owner, other, kaggle.StagePlan{Key: owner.StageKey, Bundle: envelope, WorkersPerSession: owner.WorkersPerSession}, cfg, file, provider, calls}
}
func cmsWait(t *testing.T, condition func() bool) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !condition() {
		select {
		case <-timer.C:
			t.Fatal("local CPU service fixture timed out")
		case <-tick.C:
		}
	}
}
func TestCPUManagedPureCancellation(t *testing.T) {
	fatal := errors.New("unexpected metadata commit failure")
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"direct", context.Canceled, true},
		{"wrapped", fmt.Errorf("loop: %w", context.Canceled), true},
		{"all-joined", errors.Join(context.Canceled, fmt.Errorf("nested: %w", context.Canceled)), true},
		{"fatal", fatal, false},
		{"mixed", errors.Join(context.Canceled, fatal), false},
		{"nested-mixed", fmt.Errorf("finish: %w", errors.Join(context.Canceled, errors.Join(context.Canceled, fatal))), false},
		{"deadline", context.DeadlineExceeded, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := platform.IsPureCancellation(tc.err); got != tc.want {
				t.Fatalf("pureCancellation=%v want%v", got, tc.want)
			}
		})
	}
}
func TestCPUManagedFilesAndSecretBounds(t *testing.T) {
	if service, err := loadCPUManagedService(context.Background(), nil, ""); err != nil || service != nil {
		t.Fatal("disabled service performed work", err)
	}
	dir := t.TempDir()
	normal := filepath.Join(dir, "regular")
	if err := os.WriteFile(normal, []byte(`{}`), 0600); err != nil {
		t.Fatal(err)
	}
	fifo := filepath.Join(dir, "fifo")
	if err := unix.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(normal, link); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{fifo, link, dir} {
		if _, err := cpuServiceRead(file, contracts.MaxMetadataBytes, false); err == nil {
			t.Fatal("nonregular/symlink accepted", file)
		}
	}
	for _, body := range []string{`{"schema_version":1,"authorization":""}`, `{"schema_version":1,"authorization":"Bearer secret\r\nInjected: yes"}`, `{"schema_version":1,"authorization":"Bearer secret\u0000"}`, `{"schema_version":1,"authorization":"secret","authorization":"other"}`, `{"schema_version":1,"authorization":"secret","unexpected":true}`, strings.Repeat("secret", 3000)} {
		if err := os.WriteFile(normal, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := cpuServiceAuthorization(normal); err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatal("invalid secret accepted or exposed", err)
		}
	}
	cmsWrite(t, normal, map[string]any{"schema_version": 1, "authorization": cmsFakeAuthorization})
	for _, mode := range []os.FileMode{0644, 0640, 0700, os.ModeSetuid | 0600, os.ModeSetgid | 0600, os.ModeSticky | 0600} {
		if err := os.Chmod(normal, mode); err != nil {
			t.Fatal(err)
		}
		if _, err := cpuServiceAuthorization(normal); err == nil {
			t.Fatal("unprotected secret accepted", mode)
		}
	}
	for _, mode := range []os.FileMode{0400, 0600} {
		if err := os.Chmod(normal, mode); err != nil {
			t.Fatal(err)
		}
		if value, err := cpuServiceAuthorization(normal); err != nil || value != cmsFakeAuthorization {
			t.Fatal("protected fake secret rejected", err)
		}
	}
	for _, n := range []int64{0, -1, math.MaxInt64} {
		if _, err := cpuServiceDuration(n); err == nil {
			t.Fatal("invalid duration", n)
		}
	}
}
func TestCPUManagedStrictConfigAndLocalAuthority(t *testing.T) {
	f := cmsNew(t)
	for _, tc := range []struct {
		name string
		edit func(map[string]any)
	}{{"version", func(m map[string]any) { m["schema_version"] = 2 }}, {"null-input", func(m map[string]any) { m["input"] = nil }}, {"request-source", func(m map[string]any) { m["source"] = "unapproved" }}, {"unknown-owner", func(m map[string]any) { m["owner_id"] = "not-sealed" }}, {"interval-overflow", func(m map[string]any) { m["interval_millis"] = int64(math.MaxInt64) }}, {"timeout-zero", func(m map[string]any) { m["http"].(map[string]any)["timeout_millis"] = 0 }}, {"internet-missing", func(m map[string]any) { delete(m["http"].(map[string]any), "internet") }}, {"internet-null", func(m map[string]any) { m["http"].(map[string]any)["internet"] = nil }}, {"destination-owner", func(m map[string]any) { delete(m["http"].(map[string]any), "owner") }}, {"destination-slug", func(m map[string]any) { delete(m["http"].(map[string]any), "slug") }}, {"source-bound", func(m map[string]any) { m["http"].(map[string]any)["max_source_bytes"] = 1 }}, {"private-input", func(m map[string]any) { m["input"].(map[string]any)["ref"].(map[string]any)["private"] = false }}, {"input-bundle", func(m map[string]any) { m["input"].(map[string]any)["bundle_digest"] = contracts.Hash([]byte("wrong")) }}, {"agent-missing", func(m map[string]any) { delete(m["bootstrap"].(map[string]any), "agent_artifact") }},
		{"deployment-budget-missing", func(m map[string]any) { delete(m["bootstrap"].(map[string]any), "deployment_budget_bytes") }},
		{"deployment-budget-zero", func(m map[string]any) { m["bootstrap"].(map[string]any)["deployment_budget_bytes"] = 0 }},
		{"legacy-metadata-budget", func(m map[string]any) {
			bootstrap := m["bootstrap"].(map[string]any)
			bootstrap["metadata_budget_bytes"] = bootstrap["deployment_budget_bytes"]
			delete(bootstrap, "deployment_budget_bytes")
		}},
		{"competing-budget-fields", func(m map[string]any) { m["bootstrap"].(map[string]any)["metadata_budget_bytes"] = 1 }}} {
		t.Run(tc.name, func(t *testing.T) {
			var value map[string]any
			if err := json.Unmarshal(encodedKPC(t, f.cfg), &value); err != nil {
				t.Fatal(err)
			}
			tc.edit(value)
			cmsWrite(t, f.configFile, value)
			service, err := loadCPUManagedService(context.Background(), f.c, f.configFile)
			if service != nil {
				service.close()
			}
			if err == nil {
				t.Fatal("invalid configuration accepted")
			}
			if f.calls.Load() != 0 {
				t.Fatal("invalid config contacted provider")
			}
		})
	}
	for _, body := range []string{`{}`, `{"schema_version":1,"schema_version":1}`, string(encodedKPC(t, f.cfg)) + ` {}`, strings.Repeat(" ", contracts.MaxMetadataBytes+1)} {
		if err := os.WriteFile(f.configFile, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadCPUManagedService(context.Background(), f.c, f.configFile); err == nil {
			t.Fatal("invalid JSON accepted")
		}
	}
}
func TestCPUManagedSnapshotScopePinAndDestination(t *testing.T) {
	f := cmsNew(t)
	ctx := context.Background()
	service, err := loadCPUManagedService(ctx, f.c, f.configFile)
	if err != nil {
		t.Fatal(err)
	}
	defer service.close()
	proposed, err := service.setup(ctx, f.owner, f.plan, nil)
	if err != nil {
		t.Fatal(err)
	}
	request, _ := http.NewRequest("POST", f.provider.URL+"/v1/kernels.KernelsApiService/SaveKernel", nil)
	if err = proposed.Authorize(request); err != nil || request.Header.Get("Authorization") != cmsFakeAuthorization {
		t.Fatal("fake authorization mapping", err)
	}
	foreign, _ := http.NewRequest("POST", "https://unrelated.invalid", nil)
	if err = proposed.Authorize(foreign); err == nil || foreign.Header.Get("Authorization") != "" {
		t.Fatal("authorization escaped exact origin")
	}
	if proposed.Owner == proposed.QualifiedInput.Ref.Owner || strings.Contains(proposed.Source.Text, cmsFakeAuthorization) {
		t.Fatal("dataset owner inferred as destination or secret copied to source")
	}
	// Loading is a snapshot, not a hot-reloaded secret/configuration path.
	cmsWrite(t, f.cfg.HTTP.AuthorizationFile, map[string]any{"schema_version": 1, "authorization": "Bearer changed-fake"})
	again, _ := http.NewRequest("POST", f.provider.URL, nil)
	if err = proposed.Authorize(again); err != nil || again.Header.Get("Authorization") != cmsFakeAuthorization {
		t.Fatal("authorization was reloaded", err)
	}
	cmsWrite(t, f.cfg.HTTP.AuthorizationFile, map[string]any{"schema_version": 1, "authorization": cmsFakeAuthorization})
	before, err := f.c.ManagedSession(ctx, f.other.ID)
	if err != nil {
		t.Fatal(err)
	}
	running, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- f.c.RunKaggleCPUSessions(running, service.ownerID, service.setup, service.interval) }()
	cmsWait(t, func() bool { return f.calls.Load() >= 2 })
	cancel()
	select {
	case err = <-done:
		if !platform.IsPureCancellation(err) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("service did not join")
	}
	after, err := f.c.ManagedSession(ctx, f.other.ID)
	if err != nil || !bytes.Equal(encodedKPC(t, before), encodedKPC(t, after)) {
		t.Fatal("unconfigured owner mutated", err)
	}
	pinned, err := f.c.ManagedSession(ctx, f.owner.ID)
	if err != nil || pinned.PreparedSource == nil || pinned.PreparedSource.Digest != proposed.Source.SHA256 || pinned.CandidateExecution == nil || pinned.CandidateExecution.Version != 7 || pinned.Execution != nil || !pinned.SlotHeld {
		t.Fatal("source/hint authority not retained", pinned, err)
	}
	f.cfg.Bootstrap.DeploymentBudgetBytes = 1 // Re-rendering would fail; the pinned source is authoritative.
	cmsWrite(t, f.configFile, f.cfg)
	resumed, err := loadCPUManagedService(ctx, f.c, f.configFile)
	if err != nil {
		t.Fatal("pinned startup regenerated source", err)
	}
	defer resumed.close()
	recovered, err := resumed.setup(ctx, pinned, f.plan, &proposed.Source)
	if err != nil || recovered.Source != proposed.Source {
		t.Fatal("original source changed", err)
	}
	f.cfg.HTTP.Owner = "changed-notebook-owner"
	cmsWrite(t, f.configFile, f.cfg)
	if redirected, err := loadCPUManagedService(ctx, f.c, f.configFile); err == nil {
		redirected.close()
		t.Fatal("retained exact candidate redirected")
	}
	f.cfg.HTTP.Owner = "notebook-owner"
	f.cfg.Input.Ref.Version++
	cmsWrite(t, f.configFile, f.cfg)
	mismatch, err := loadCPUManagedService(ctx, f.c, f.configFile)
	if err != nil {
		t.Fatal(err)
	}
	defer mismatch.close()
	if _, err = mismatch.setup(ctx, pinned, f.plan, &proposed.Source); err == nil {
		t.Fatal("pinned private input changed")
	}
}
func TestCPUManagedProductionMainStartupStop(t *testing.T) {
	f := cmsNew(t)
	if err := f.c.Close(); err != nil {
		t.Fatal(err)
	}
	pair := f.provider.TLS.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	keyFile := filepath.Join(t.TempDir(), "fake-server-key.pem")
	if err = os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0600); err != nil {
		t.Fatal(err)
	}
	policyFile := filepath.Join(t.TempDir(), "policy.json")
	cmsWrite(t, policyFile, f.controllerConfig.ResourcePolicy)
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"-test.run=^TestFiniteMainEntryHelper$", "--", "--finite-main-helper", "--root", f.controllerConfig.Root, "--listen", "127.0.0.1:0", "--resource-policy", policyFile, "--ca", f.cfg.HTTP.CAFile, "--cert", f.cfg.HTTP.CAFile, "--key", keyFile, "--validator", executable, "--kaggle-cpu-service-config", f.configFile}
	command := exec.Command(executable, args...)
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
	cleanup := func() {
		once.Do(func() {
			command.Process.Signal(syscall.SIGTERM)
			select {
			case waitErr = <-done:
			case <-time.After(5 * time.Second):
				command.Process.Kill()
				waitErr = <-done
			}
		})
	}
	t.Cleanup(cleanup)
	cmsWait(t, func() bool { return f.calls.Load() >= 2 })
	cleanup()
	if waitErr != nil {
		t.Fatalf("production main stop: %v %s", waitErr, output.String())
	}
	if strings.Contains(output.String(), cmsFakeAuthorization) {
		t.Fatal("secret leaked to main output")
	}
	reopened, err := controller.Open(f.controllerConfig)
	if err != nil {
		t.Fatal("main retained root after shutdown", err)
	}
	defer reopened.Close()
	owner, err := reopened.ManagedSession(context.Background(), f.owner.ID)
	if err != nil || owner.PreparedSource == nil || owner.CandidateExecution == nil || owner.ActiveInstance != "" || !owner.SlotHeld {
		t.Fatal("main did not commit/join original owner operation", owner, err)
	}
	// The version fast path must never open service configuration or credentials.
	out, err := exec.Command(executable, "-test.run=^TestFiniteMainEntryHelper$", "--", "--finite-main-helper", "--version", "--kaggle-cpu-service-config", "/missing/service.json").CombinedOutput()
	if err != nil || !bytes.Contains(out, []byte(`"schema_version":1`)) {
		t.Fatalf("version service regression: %s %v", out, err)
	}
}
