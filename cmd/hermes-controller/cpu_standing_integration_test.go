package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
	"hermes/internal/platform"
)

// Only the normal local loader/entry/controller/HTTP path runs. Prepared source
// and approved Linux artifacts are inert bytes; no interpreter is invoked.
type csiProvider struct {
	t                             *testing.T
	seed                          *cmaFixture
	server                        *httptest.Server
	mu                            sync.Mutex
	sources                       map[string]kaggle.PreparedSource
	saves                         map[string]int
	datasets                      map[string]int
	starts, puts                  int
	allowATerminal                atomic.Bool
	statusA, statusB, collections atomic.Int64
	controller                    atomic.Pointer[controller.Controller]
}

func (p *csiProvider) serve(w http.ResponseWriter, r *http.Request) {
	reply := func(value any) {
		w.Header().Set("Content-Type", "application/json")
		if json.NewEncoder(w).Encode(value) != nil {
			p.t.Error("synthetic response write failed")
		}
	}
	if strings.HasPrefix(r.URL.Path, "/upload/") {
		index, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/upload/"))
		if err != nil {
			p.t.Error("invalid synthetic upload identity")
			http.Error(w, "invalid upload", 400)
			return
		}
		file := p.seed.manifest.Files[index%len(p.seed.manifest.Files)]
		body, err := io.ReadAll(io.LimitReader(r.Body, file.Artifact.Size+1))
		if r.Method != "PUT" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || err != nil || r.ContentLength != file.Artifact.Size || !bytes.Equal(body, p.seed.payloads[file.Artifact.Digest]) {
			p.t.Error("standing upload changed approved original bytes or authority")
		}
		p.mu.Lock()
		p.puts++
		p.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		return
	}
	if r.Method != "POST" || r.Header.Get("Authorization") != cmsFakeAuthorization {
		p.t.Error("unexpected synthetic API authority")
		http.Error(w, "unauthorized", 403)
		return
	}
	switch filepath.Base(r.URL.Path) {
	case "StartBlobUpload":
		p.mu.Lock()
		index := p.starts
		p.starts++
		p.mu.Unlock()
		reply(map[string]any{"token": fmt.Sprintf("inert-upload-%d", index), "createUrl": fmt.Sprintf("%s/upload/%d", p.server.URL, index)})
	case "CreateDataset":
		var request struct {
			OwnerSlug, Slug, Title, LicenseName string
			IsPrivate                           bool
		}
		if json.NewDecoder(r.Body).Decode(&request) != nil || request.OwnerSlug != "dataset-owner" || !request.IsPrivate || !strings.HasPrefix(request.Slug, "standing-input-") {
			p.t.Error("standing dataset scope/privacy changed")
		}
		p.mu.Lock()
		p.datasets[request.Slug]++
		p.mu.Unlock()
		reply(map[string]any{"ref": request.OwnerSlug + "/" + request.Slug})
	case "GetDataset":
		var request struct{ OwnerSlug, DatasetSlug string }
		if json.NewDecoder(r.Body).Decode(&request) != nil {
			p.t.Error("invalid dataset read")
		}
		p.mu.Lock()
		created := p.datasets[request.DatasetSlug] > 0
		p.mu.Unlock()
		if !created {
			http.Error(w, "not created", 404)
			return
		}
		reply(map[string]any{"id": 91, "ref": request.OwnerSlug + "/" + request.DatasetSlug, "isPrivate": true, "currentVersionNumber": 1, "versions": []map[string]any{{"versionNumber": 1, "status": "Ready"}}})
	case "GetDatasetStatus":
		reply(map[string]any{"status": "READY"})
	case "ListDatasetFiles":
		var request struct {
			OwnerSlug, DatasetSlug string
			DatasetVersionNumber   int
		}
		if json.NewDecoder(r.Body).Decode(&request) != nil || request.OwnerSlug != "dataset-owner" || request.DatasetVersionNumber != 1 {
			p.t.Error("standing dataset inventory lost exact private version")
		}
		var files []map[string]any
		for _, file := range p.seed.manifest.Files {
			files = append(files, map[string]any{"name": file.Path, "totalBytes": file.Artifact.Size})
		}
		reply(map[string]any{"datasetFiles": files})
	case "SaveKernel":
		var request struct {
			Slug, Text string
			IsPrivate  bool
		}
		if json.NewDecoder(r.Body).Decode(&request) != nil || !request.IsPrivate {
			p.t.Error("invalid standing private source submission")
		}
		source, err := kaggle.ParseCPUPreparedSource(request.Text)
		if err != nil {
			p.t.Error("standing source was not sealed")
			http.Error(w, "invalid source", 400)
			return
		}
		slug := strings.TrimPrefix(request.Slug, "notebook-owner/")
		if slug == request.Slug {
			p.t.Error("standing notebook owner changed")
		}
		p.mu.Lock()
		p.sources[slug] = source
		p.saves[slug]++
		count := p.saves[slug]
		created := p.datasets[source.Binding.Input.Slug]
		p.mu.Unlock()
		if count != 1 || created != 1 {
			p.t.Error("standing Save was repeated or preceded its private dataset")
		}
		if c := p.controller.Load(); c != nil {
			ownerID := strings.TrimSuffix(source.Binding.SubmissionKey, "-execution")
			owner, err := c.ManagedSession(context.Background(), ownerID)
			if err != nil || owner.Phase != controller.ManagedSubmitting || owner.PreparedSource == nil || owner.PreparedSource.Digest != source.SHA256 {
				p.t.Error("standing Save preceded durable source pin/intent")
			}
		}
		reply(map[string]any{"ref": request.Slug, "versionNumber": 7, "kernelId": 99})
	case "GetKernel", "GetKernelSessionStatus", "ListKernelSessionOutput":
		var request struct{ UserName, KernelSlug, VersionLabel string }
		if json.NewDecoder(r.Body).Decode(&request) != nil || request.UserName != "notebook-owner" || request.VersionLabel != "v7" {
			p.t.Error("standing provider read was not exact v7")
		}
		p.mu.Lock()
		source, exists := p.sources[request.KernelSlug]
		p.mu.Unlock()
		if !exists {
			http.Error(w, "unknown notebook", 404)
			return
		}
		switch filepath.Base(r.URL.Path) {
		case "GetKernel":
			reply(map[string]any{"metadata": map[string]any{"id": 99, "ref": "notebook-owner/" + request.KernelSlug, "currentVersionNumber": 7, "isPrivate": true, "enableGpu": false, "enableTpu": false, "enableInternet": false, "datasetDataSources": []string{source.Binding.Input.Owner + "/" + source.Binding.Input.Slug}}, "blob": map[string]any{"source": source.Text, "language": "python", "kernelType": "script"}})
		case "GetKernelSessionStatus":
			status := "RUNNING"
			if strings.HasSuffix(request.KernelSlug, "-1") {
				p.statusA.Add(1)
				if p.allowATerminal.Load() {
					status = "COMPLETE"
				}
			} else {
				p.statusB.Add(1)
			}
			reply(map[string]any{"status": status})
		case "ListKernelSessionOutput":
			p.collections.Add(1)
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			reply(map[string]any{"files": []any{}, "log": ""})
		}
	default:
		p.t.Error("unexpected synthetic standing API operation")
		http.Error(w, "unexpected", 500)
	}
}
func TestStandingCPUNormalCallerSuccessiveFiniteBatchesAndRestart(t *testing.T) {
	ctx := context.Background()
	seed := cmaNew(t)
	if err := seed.c.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := seed.controllerConfig
	cfg.Root = filepath.Join(t.TempDir(), "standing-controller")
	c, err := controller.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { c.Close() }()
	for digest, body := range seed.payloads {
		if err = c.PublishArtifact(ctx, digest, int64(len(body)), "", bytes.NewReader(body)); err != nil {
			t.Fatal(err)
		}
	}
	profile := seed.plan.Bundle.Bundle.KaggleCPU.Profile
	refs := seed.plan.Bundle.Bundle.RuntimeRefs
	if err = c.ConfigureKaggleCPUPlanning(ctx, profile, "controller", refs); err != nil {
		t.Fatal(err)
	}
	cpsSubmit(t, c, "standing-run", 2)
	provider := &csiProvider{t: t, seed: seed, sources: map[string]kaggle.PreparedSource{}, saves: map[string]int{}, datasets: map[string]int{}}
	provider.server = httptest.NewTLSServer(http.HandlerFunc(provider.serve))
	defer provider.server.Close()
	provider.controller.Store(c)
	var service cpuServiceConfig
	if err = json.Unmarshal(encodedKPC(t, seed.cfg), &service); err != nil {
		t.Fatal(err)
	}
	service.OwnerID = ""
	service.PlanRequest = nil
	service.Input = nil
	cap := int64(2)
	service.StandingPlan = &cpuStandingPlan{ServiceID: "caller-standing", MemberLimit: 1, StopAfterMillis: 120000, TerminateAfterMillis: 180000, HandoffAfterMillis: 300000, MaxSealedBatches: &cap}
	service.HTTP.Origin = provider.server.URL
	service.HTTP.Slug = "standing-kernel-{sequence}"
	service.HTTP.CapacityRefusalCooldownMillis = 20
	service.HTTP.CAFile = filepath.Join(t.TempDir(), "ca.pem")
	if err = os.WriteFile(service.HTTP.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: provider.server.Certificate().Raw}), 0644); err != nil {
		t.Fatal(err)
	}
	service.InputStaging.Dataset.Slug = "standing-input-{sequence}"
	service.InputStaging.Dataset.Title = "Standing input {sequence}"
	service.InputStaging.UploadOrigins = []string{provider.server.URL}
	service.Bootstrap.InputRoot = "/input/{dataset_slug}"
	service.Bootstrap.AgentPath = "/input/{dataset_slug}/hermes-agent"
	service.Bootstrap.PrivateRoot = "/private/session-{sequence}"
	service.Bootstrap.PublicationRoot = "/working/compact-{sequence}"
	service.Bootstrap.MetadataDirectory = "/metadata/session-{sequence}"
	for i := range service.Bootstrap.Runtimes {
		service.Bootstrap.Runtimes[i].Argv[0] = "/input/{dataset_slug}/blobs/" + service.Bootstrap.Runtimes[i].Reference.Executable.Digest
	}
	file := cpsFile(t, service)
	approval := controller.ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}
	entries, err := loadCPUManagedServices(ctx, c, []string{file}, &approval)
	if err != nil || len(entries) != 1 {
		t.Fatal("normal standing loader failed", err)
	}
	defer func() { cpsClose(entries) }()
	op := cpsRun(t, c, entries[0])
	var a controller.ManagedSession
	var state controller.StandingCPUState
	cpsWait(t, op, func() bool {
		state, err = c.StandingKaggleCPUState(ctx, service.StandingPlan.ServiceID)
		if err != nil || state.LatestOrdinal != 1 {
			return false
		}
		a, err = c.ManagedSession(ctx, state.LatestOwnerID)
		return err == nil && a.Execution != nil && provider.statusA.Load() > 0
	})
	if !a.SlotHeld || a.ExecutionTerminal || provider.statusB.Load() != 0 {
		t.Fatal("second batch appeared before original exact logical terminal proof")
	}
	aID := a.ID
	aBundle, err := c.FiniteBundle(ctx, a.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	aSource := *a.PreparedSource
	provider.allowATerminal.Store(true)
	var b controller.ManagedSession
	cpsWait(t, op, func() bool {
		state, err = c.StandingKaggleCPUState(ctx, service.StandingPlan.ServiceID)
		if err != nil || state.LatestOrdinal != 2 {
			return false
		}
		b, err = c.ManagedSession(ctx, state.LatestOwnerID)
		return err == nil && b.Execution != nil && provider.collections.Load() > 0
	})
	a, err = c.ManagedSession(ctx, aID)
	if err != nil || !a.ExecutionTerminal || a.SlotHeld || a.CollectionComplete || a.PreparedSource == nil || *a.PreparedSource != aSource {
		t.Fatal("A collection state was confused with execution-slot proof", err)
	}
	bBundle, err := c.FiniteBundle(ctx, b.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	if a.ID == b.ID || a.BundleDigest == b.BundleDigest || a.PreparedSource.Digest == b.PreparedSource.Digest || a.Input.Slug != "standing-input-1" || b.Input.Slug != "standing-input-2" || a.Execution.Slug != "standing-kernel-1" || b.Execution.Slug != "standing-kernel-2" {
		t.Fatal("successive templates/pins/owner identities were reused")
	}
	if !bBundle.Bundle.Members[0].Work.Assignment.StopNewUnitsAt.After(aBundle.Bundle.Members[0].Work.Assignment.StopNewUnitsAt) {
		t.Fatal("new batch did not receive fresh bounded windows")
	}
	for _, member := range aBundle.Bundle.Members {
		status, e := c.UnitStatus(ctx, member.Work.Assignment.RunID, member.Work.Units[0].UnitID)
		if e != nil || status.Owner == nil || status.Owner.AssignmentID != member.Work.Assignment.AssignmentID || status.AcceptedCandidate != "" {
			t.Fatal("provider terminal proof released original scientific member", e)
		}
	}
	ack, err := c.FiniteAcknowledgment(ctx, a.BundleDigest)
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range ack.Members {
		if member.FinalDigest != "" {
			t.Fatal("standing caller invented an SDK final")
		}
	}
	// Cap exhaustion ends issuance, not the bounded recovery advancers.
	cpsWait(t, op, func() bool { return provider.statusB.Load() >= 2 })
	select {
	case <-op.done:
		t.Fatal("cap completion stopped recovery workers")
	default:
	}
	op.stop(t)
	cpsClose(entries)
	originalA, _ := c.FiniteBundle(ctx, a.BundleID)
	if !bytes.Equal(encodedKPC(t, aBundle), encodedKPC(t, originalA)) {
		t.Fatal("A's original bundle/windows were renewed")
	}
	// Canceled metadata binding is pure; actual provider requests retain ctx.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = c.ManagedCPUServiceWidth(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal("width lookup did not respect pre-cancellation")
	}
	provider.mu.Lock()
	sourceA := provider.sources["standing-kernel-1"]
	starts, puts := provider.starts, provider.puts
	provider.mu.Unlock()
	beforeStatus := provider.statusA.Load() + provider.statusB.Load()
	prepared, err := prepareCPUManagedService(file)
	if err != nil {
		t.Fatal(err)
	}
	setupCfg, err := prepared.standingSetup(c)(canceled, a, kaggle.StagePlan{Key: a.StageKey, Bundle: aBundle, WorkersPerSession: a.WorkersPerSession}, &sourceA)
	if err != nil && !platform.IsPureCancellation(err) {
		prepared.close()
		t.Fatal("metadata cancellation introduced an independent SQL/invariant failure", err)
	}
	if err != nil {
		// Cancellation may legitimately win the initial provenance read. Bind
		// normally, then exercise the actual provider with that canceled ctx.
		setupCfg, err = prepared.standingSetup(c)(ctx, a, kaggle.StagePlan{Key: a.StageKey, Bundle: aBundle, WorkersPerSession: a.WorkersPerSession}, &sourceA)
		if err != nil {
			prepared.close()
			t.Fatal("standing metadata bind failed", err)
		}
	}
	client, err := kaggle.NewCPUHTTP(setupCfg)
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Status(canceled, *a.Execution)
	prepared.close()
	if !errors.Is(err, context.Canceled) || provider.statusA.Load()+provider.statusB.Load() != beforeStatus {
		t.Fatal("metadata cancellation did not reach provider IO without a request")
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err = controller.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	provider.controller.Store(c)
	if err = c.ConfigureKaggleCPUPlanning(ctx, profile, "controller", refs); err != nil {
		t.Fatal(err)
	}
	// A prospective rollout can keep this exact old template recovery-only.
	// Its unchanged digest still binds original pins; no next ordinal is read
	// or issued by this entry, and existing observation/collection continues.
	service.RecoveryOnly = true
	cmsWrite(t, file, service)
	entries, err = loadCPUManagedServices(ctx, c, []string{file}, nil)
	if err != nil {
		t.Fatal("same-root recovery-only standing restart failed", err)
	}
	beforeB := provider.statusB.Load()
	resumed := cpsRun(t, c, entries[0])
	cpsWait(t, resumed, func() bool { return provider.statusB.Load() > beforeB })
	resumed.stop(t)
	afterState, err := c.StandingKaggleCPUState(ctx, service.StandingPlan.ServiceID)
	if err != nil || afterState.LatestOrdinal != 2 || afterState.LatestOwnerID != b.ID {
		t.Fatal("restart issued another owner beyond the original cap", err)
	}
	provider.mu.Lock()
	defer provider.mu.Unlock()
	if provider.starts != starts || provider.puts != puts || len(provider.datasets) != 2 || provider.datasets["standing-input-1"] != 1 || provider.datasets["standing-input-2"] != 1 || provider.saves["standing-kernel-1"] != 1 || provider.saves["standing-kernel-2"] != 1 {
		t.Fatal("restart repeated private input or Save effects")
	}
	for _, owner := range []controller.ManagedSession{a, b} {
		saved, e := c.ManagedSession(ctx, owner.ID)
		if e != nil || saved.BundleDigest != owner.BundleDigest || saved.PreparedSource == nil || *saved.PreparedSource != *owner.PreparedSource {
			t.Fatal("restart rebound original source or finite identity", e)
		}
	}
}
