package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
	"hermes/internal/controllerhttp"
)

// Reuse the existing private-input/source transport fixture. Only listing
// behavior differs: A becomes inaccessible, D stays healthy, both stay RUNNING.
// No supplied executable or generated notebook source is executed.
type demandStandingProvider struct {
	base                 *csiProvider
	inaccessible         atomic.Bool
	aFailures, dListings atomic.Int64
}

func (p *demandStandingProvider) serve(w http.ResponseWriter, r *http.Request) {
	if !strings.HasSuffix(r.URL.Path, "/ListKernelSessionOutput") {
		p.base.serve(w, r)
		return
	}
	if r.Method != "POST" || r.Header.Get("Authorization") != cmsFakeAuthorization {
		p.base.t.Error("unexpected listing authority")
		http.Error(w, "forbidden", 403)
		return
	}
	var request struct {
		UserName, KernelSlug, VersionLabel, PageToken string
		PageSize                                      int
	}
	if contracts.Decode(r.Body, &request) != nil || request.UserName != "notebook-owner" || request.VersionLabel != "v7" {
		p.base.t.Error("listing lost exact original execution version")
		http.Error(w, "invalid", 400)
		return
	}
	p.base.mu.Lock()
	_, known := p.base.sources[request.KernelSlug]
	p.base.mu.Unlock()
	if !known {
		p.base.t.Error("listing preceded original Save")
		http.Error(w, "unknown", 404)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	switch request.KernelSlug {
	case "standing-kernel-1":
		if p.inaccessible.Load() {
			p.aFailures.Add(1)
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
		}
	case "standing-kernel-2":
		p.dListings.Add(1)
	default:
		p.base.t.Error("unexpected third execution appeared despite healthy replacement")
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"files": []any{}, "log": ""})
}
func TestDemandStandingNormalEntryOverlappingSameUnitAndRestart(t *testing.T) {
	ctx := context.Background()
	seed := cmaNew(t)
	if err := seed.c.Close(); err != nil {
		t.Fatal(err)
	}
	cfg := seed.controllerConfig
	cfg.Root = filepath.Join(t.TempDir(), "demand-controller")
	cfg.MaxAttempts = 4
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
	profile, refs := seed.plan.Bundle.Bundle.KaggleCPU.Profile, seed.plan.Bundle.Bundle.RuntimeRefs
	if err = c.ConfigureKaggleCPUPlanning(ctx, profile, "controller", refs); err != nil {
		t.Fatal(err)
	}
	// Only B demands A. No unrelated-ready work or cap/capacity exhaustion is
	// used to explain why a healthy D must prevent a third copy of A.
	submission := contracts.Submission{SchemaVersion: 1, RequestID: "demand-submit", RunID: "demand-run"}
	for _, id := range []string{"a", "b"} {
		u := contracts.Unit{SchemaVersion: 1, UnitID: id, SpecDigest: contracts.Hash([]byte(id)), Operation: "synthetic-v1", Runtime: "synthetic-v1", Validator: "synthetic-v1"}
		if id == "b" {
			u.Dependencies = []string{"a"}
		}
		submission.Units = append(submission.Units, u)
		submission.Packages = append(submission.Packages, contracts.Package{SchemaVersion: 1, PackageID: id, Units: []contracts.UnitRef{{UnitID: id, SpecDigest: u.SpecDigest}}})
	}
	req := httptest.NewRequest("POST", "https://controller.invalid/v1/runs", bytes.NewReader(encodedKPC(t, submission)))
	cert := &x509.Certificate{Subject: pkix.Name{CommonName: "operator"}}
	req.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}, VerifiedChains: [][]*x509.Certificate{{cert}}}
	response := httptest.NewRecorder()
	controllerhttp.Handler(c).ServeHTTP(response, req)
	if response.Code != http.StatusOK {
		t.Fatal("public dependency submission failed", response.Code)
	}
	base := &csiProvider{t: t, seed: seed, sources: map[string]kaggle.PreparedSource{}, saves: map[string]int{}, datasets: map[string]int{}}
	provider := &demandStandingProvider{base: base}
	base.server = httptest.NewTLSServer(http.HandlerFunc(provider.serve))
	defer base.server.Close()
	base.controller.Store(c)
	var service cpuServiceConfig
	if err = json.Unmarshal(encodedKPC(t, seed.cfg), &service); err != nil {
		t.Fatal(err)
	}
	service.OwnerID = ""
	service.PlanRequest = nil
	service.Input = nil
	sealCap := int64(3)
	service.StandingPlan = &cpuStandingPlan{ServiceID: "demand-standing", MemberLimit: 1, StopAfterMillis: 120000, TerminateAfterMillis: 180000, HandoffAfterMillis: 300000, MaxSealedBatches: &sealCap}
	service.HTTP.Origin = base.server.URL
	service.HTTP.Slug = "standing-kernel-{sequence}"
	service.HTTP.CapacityRefusalCooldownMillis = 20
	service.HTTP.CAFile = filepath.Join(t.TempDir(), "ca.pem")
	if err = os.WriteFile(service.HTTP.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: base.server.Certificate().Raw}), 0644); err != nil {
		t.Fatal(err)
	}
	service.InputStaging.Dataset.Slug = "standing-input-{sequence}"
	service.InputStaging.Dataset.Title = "Demand input {sequence}"
	service.InputStaging.UploadOrigins = []string{base.server.URL}
	service.Bootstrap.InputRoot = "/input/{dataset_slug}"
	service.Bootstrap.AgentPath = "/input/{dataset_slug}/hermes-agent"
	service.Bootstrap.PrivateRoot = "/private/session-{sequence}"
	service.Bootstrap.PublicationRoot = "/working/compact-{sequence}"
	service.Bootstrap.MetadataDirectory = "/metadata/session-{sequence}"
	for i := range service.Bootstrap.Runtimes {
		service.Bootstrap.Runtimes[i].Argv[0] = "/input/{dataset_slug}/blobs/" + service.Bootstrap.Runtimes[i].Reference.Executable.Digest
	}
	file := cpsFile(t, service)
	approval := controller.ManagedConfig{MaxSessions: 3, WorkersPerSession: 1}
	entries, err := loadCPUManagedServices(ctx, c, []string{file}, &approval)
	if err != nil || len(entries) != 1 {
		t.Fatal("normal standing demand loader failed", err)
	}
	defer func() { cpsClose(entries) }()
	op := cpsRun(t, c, entries[0])
	var a, d controller.ManagedSession
	cpsWait(t, op, func() bool {
		state, e := c.StandingKaggleCPUState(ctx, service.StandingPlan.ServiceID)
		if e != nil || state.LatestOrdinal != 1 {
			return false
		}
		a, e = c.ManagedSession(ctx, state.LatestOwnerID)
		return e == nil && a.Execution != nil && base.statusA.Load() > 0
	})
	aID := a.ID
	aBundle, err := c.FiniteBundle(ctx, a.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	aPin := *a.PreparedSource
	if aBundle.Bundle.Members[0].Work.Units[0].UnitID != "a" || a.ExecutionTerminal || !a.SlotHeld {
		t.Fatal("original demand predecessor was not the held running execution")
	}
	provider.inaccessible.Store(true)
	cpsWait(t, op, func() bool {
		state, e := c.StandingKaggleCPUState(ctx, service.StandingPlan.ServiceID)
		if e != nil || state.LatestOrdinal != 2 {
			return false
		}
		d, e = c.ManagedSession(ctx, state.LatestOwnerID)
		return e == nil && d.Execution != nil && provider.dListings.Load() > 0
	})
	dBundle, err := c.FiniteBundle(ctx, d.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	dPin := *d.PreparedSource
	am, dm := aBundle.Bundle.Members[0], dBundle.Bundle.Members[0]
	if a.ID == d.ID || a.BundleDigest == d.BundleDigest || am.Work.Assignment.AssignmentID == dm.Work.Assignment.AssignmentID || am.Work.Assignment.RunID != dm.Work.Assignment.RunID || am.Work.Units[0].UnitID != dm.Work.Units[0].UnitID || am.Work.Units[0].SpecDigest != dm.Work.Units[0].SpecDigest {
		t.Fatal("standing caller issued independent work rather than overlapping original unit")
	}
	if !dm.Work.Assignment.StopNewUnitsAt.After(am.Work.Assignment.StopNewUnitsAt) || aPin.Digest == dPin.Digest || d.Execution.Slug != "standing-kernel-2" || d.Input.Slug != "standing-input-2" {
		t.Fatal("replacement reused original source/identity/windows")
	}
	assertHeld := func() {
		t.Helper()
		for _, id := range []string{aID, d.ID} {
			owner, e := c.ManagedSession(ctx, id)
			if e != nil || !owner.SlotHeld || owner.ExecutionTerminal || owner.Execution == nil {
				t.Fatal("overlap fixture released a running session", e)
			}
		}
		status, e := c.UnitStatus(ctx, "demand-run", "a")
		if e != nil || len(status.Owners) != 2 || status.AttemptsUsed != 2 || status.AttemptLimit != 4 || status.AcceptedCandidate != "" {
			t.Fatal("overlap did not retain and charge both original attempts", e)
		}
		found := map[string]bool{}
		for _, owner := range status.Owners {
			found[owner.AssignmentID] = true
		}
		if !found[am.Work.Assignment.AssignmentID] || !found[dm.Work.Assignment.AssignmentID] {
			t.Fatal("overlap replaced rather than retained original owner")
		}
		blocked, e := c.UnitStatus(ctx, "demand-run", "b")
		if e != nil || blocked.DependenciesMissing != 1 || len(blocked.Owners) != 0 || blocked.AcceptedCandidate != "" {
			t.Fatal("dependent advanced without canonical acceptance", e)
		}
		for _, bundle := range []contracts.FiniteBundleEnvelope{aBundle, dBundle} {
			member := bundle.Bundle.Members[0]
			resources, e := c.ResourceStatus(ctx, bundle.Bundle.HostID)
			if e != nil {
				t.Fatal(e)
			}
			if resources.KnownReserved.CPUMilli < resources.Approval.Baseline.CPUMilli+member.Work.Assignment.Allocation.Resources.CPUMilli {
				t.Fatal("overlapping allocation was not charged")
			}
		}
	}
	assertHeld()
	// Three fresh actual A429 responses occur with a healthy D and spare third
	// session, seal and attempt budgets. Absence of E is not a cap-only check.
	beforeA, beforeD := provider.aFailures.Load(), provider.dListings.Load()
	cpsWait(t, op, func() bool { return provider.aFailures.Load() >= beforeA+3 && provider.dListings.Load() > beforeD })
	state, err := c.StandingKaggleCPUState(ctx, service.StandingPlan.ServiceID)
	if err != nil || state.LatestOrdinal != 2 {
		t.Fatal("persistent old429 created another copy despite healthy D", err)
	}
	assertHeld()
	op.stop(t)
	cpsClose(entries)
	base.mu.Lock()
	starts, puts := base.starts, base.puts
	base.mu.Unlock()
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err = controller.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	base.controller.Store(c)
	if err = c.ConfigureKaggleCPUPlanning(ctx, profile, "controller", refs); err != nil {
		t.Fatal(err)
	}
	entries, err = loadCPUManagedServices(ctx, c, []string{file}, &approval)
	if err != nil {
		t.Fatal("same-root standing demand reload failed", err)
	}
	beforeA, beforeD = provider.aFailures.Load(), provider.dListings.Load()
	resumed := cpsRun(t, c, entries[0])
	cpsWait(t, resumed, func() bool { return provider.aFailures.Load() >= beforeA+2 && provider.dListings.Load() > beforeD })
	resumed.stop(t)
	state, err = c.StandingKaggleCPUState(ctx, service.StandingPlan.ServiceID)
	if err != nil || state.LatestOrdinal != 2 || state.LatestOwnerID != d.ID {
		t.Fatal("restart admitted another replacement despite healthy owner", err)
	}
	assertHeld()
	for _, original := range []struct {
		owner  controller.ManagedSession
		bundle contracts.FiniteBundleEnvelope
		pin    contracts.Artifact
	}{{a, aBundle, aPin}, {d, dBundle, dPin}} {
		current, e := c.ManagedSession(ctx, original.owner.ID)
		if e != nil || current.PreparedSource == nil || *current.PreparedSource != original.pin {
			t.Fatal("restart rebound immutable source", e)
		}
		envelope, e := c.FiniteBundle(ctx, current.BundleID)
		if e != nil || !bytes.Equal(encodedKPC(t, envelope), encodedKPC(t, original.bundle)) {
			t.Fatal("restart renewed sealed original member/windows", e)
		}
	}
	base.mu.Lock()
	defer base.mu.Unlock()
	if base.starts != starts || base.puts != puts || len(base.saves) != 2 || base.saves["standing-kernel-1"] != 1 || base.saves["standing-kernel-2"] != 1 || base.datasets["standing-input-1"] != 1 || base.datasets["standing-input-2"] != 1 {
		t.Fatal("demand restart repeated original external effects")
	}
}
