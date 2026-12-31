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
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
	"hermes/internal/controllerhttp"
)

func cpuLogsFrozenFixture(t *testing.T, f *cmsFixture, cfg cpuServiceConfig) (*cpuPreparedService, *atomic.Int64) {
	t.Helper()
	calls := &atomic.Int64{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/kernels.KernelsApiService/GetKernelSessionLogsStream" || r.Header.Get("Authorization") != cmsFakeAuthorization {
			t.Error("logs used changed auth or effect operation")
		}
		var req map[string]any
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		if req["versionLabel"] != "v7" {
			t.Error("lost exact version", req)
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `[{"data":"frozen logger","stream_name":"stdout","time":1}]`)
	}))
	t.Cleanup(server.Close)
	cfg.HTTP.Origin = server.URL
	if err := os.WriteFile(cfg.HTTP.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	cmsWrite(t, f.configFile, cfg)
	prepared, err := prepareCPUManagedService(f.configFile)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(prepared.close)
	// These are isolated fixture files. A log read must not reopen any of them.
	for _, file := range []string{cfg.HTTP.CAFile, cfg.HTTP.AuthorizationFile, f.configFile} {
		if err := os.WriteFile(file, []byte("replaced after frozen preparation"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	return prepared, calls
}

func TestCPUManagedLogsFrozenSingletonAndPlanSelection(t *testing.T) {
	for _, mode := range []string{"singleton", "plan"} {
		t.Run(mode, func(t *testing.T) {
			f := cmsNew(t)
			cfg := f.cfg
			if mode == "plan" {
				cfg = cicAuto(t, f)
				cfg.OwnerID = ""
				cfg.PlanRequest = &contracts.KaggleCPUPlanRequest{SchemaVersion: 1, RequestID: "logs-plan", BundleID: f.owner.BundleID, MemberLimit: 1, StopNewUnitsAt: f.plan.Bundle.Bundle.Members[0].Work.Assignment.StopNewUnitsAt, TerminateAt: f.plan.Bundle.Bundle.Members[0].Work.Assignment.TerminateAt, HandoffDeadline: f.plan.Bundle.Bundle.Members[0].Work.Assignment.HandoffDeadline}
			}
			prepared, calls := cpuLogsFrozenFixture(t, f, cfg)
			source := cpuManagedLogSource(f.c, []*cpuServiceEntry{{prepared: prepared}})
			owner := f.owner
			// Factory unit fixture: verified source/catalog validation is separately
			// covered through the real controller route; no cloud execution implied.
			owner.Execution = &kaggle.Ref{Owner: cfg.HTTP.Owner, Slug: cfg.HTTP.Slug, Version: 7, Private: true}
			if cfg.Input != nil {
				input := cfg.Input.Ref
				owner.Input = &input
			} else {
				owner.Input = &kaggle.Ref{Owner: cfg.InputStaging.Dataset.Owner, Slug: cfg.InputStaging.Dataset.Slug, Version: 1, Private: true}
			}
			owner.PreparedSource = &contracts.Artifact{Digest: contracts.Hash([]byte("synthetic pinned source metadata")), Size: 32, MediaType: "text/x-python"}
			provider, err := source(context.Background(), owner)
			if err != nil {
				t.Fatal(err)
			}
			entries := 0
			end, err := provider.ReadLogs(context.Background(), *owner.Execution, func(kaggle.CPULogEntry) error { entries++; return nil })
			if err != nil || end != "eof" || entries != 1 || calls.Load() != 1 {
				t.Fatal(end, err, entries, calls.Load())
			}
			foreign := owner
			foreign.ID = "foreign-owner"
			if _, err = source(context.Background(), foreign); !errors.Is(err, controller.ErrManagedUnavailable) {
				t.Fatal("foreign owner accepted", err)
			}
			foreign = owner
			exact := *owner.Execution
			exact.Slug = "foreign-execution"
			foreign.Execution = &exact
			if _, err = source(context.Background(), foreign); !errors.Is(err, controller.ErrManagedUnavailable) {
				t.Fatal("foreign execution accepted", err)
			}
			foreign = owner
			foreign.Execution = nil
			foreign.CandidateExecution = owner.Execution
			if _, err = source(context.Background(), foreign); !errors.Is(err, controller.ErrManagedUnavailable) || calls.Load() != 1 {
				t.Fatal("hint/config reread touched provider", err, calls.Load())
			}
		})
	}
	if cpuManagedLogSource(nil, nil) != nil {
		t.Fatal("unconfigured callback active")
	}
}

func TestCPUManagedLogsStandingBindsOriginalOrdinalAndDigest(t *testing.T) {
	f := cmsNew(t)
	cfg := cicAuto(t, f)
	cfg.OwnerID = ""
	cfg.HTTP.Slug = "log-run-{sequence}"
	cfg.HTTP.CapacityRefusalCooldownMillis = 1000
	cfg.InputStaging.Dataset.Slug = "log-input-{sequence}"
	cfg.Bootstrap.InputRoot = "/kaggle/input/datasets/automatic-dataset-owner/{dataset_slug}"
	cfg.StandingPlan = &cpuStandingPlan{ServiceID: "logs-standing", MemberLimit: 1, StopAfterMillis: 60000, TerminateAfterMillis: 120000, HandoffAfterMillis: 180000}
	prepared, calls := cpuLogsFrozenFixture(t, f, cfg)
	units := []contracts.Unit{}
	packages := []contracts.Package{}
	for _, id := range []string{"log-one", "log-two"} {
		u := contracts.Unit{SchemaVersion: 1, UnitID: id, SpecDigest: contracts.Hash([]byte(id)), Operation: "synthetic-v1", Runtime: "synthetic-v1", Validator: "synthetic-v1"}
		units = append(units, u)
		packages = append(packages, contracts.Package{SchemaVersion: 1, PackageID: id, Units: []contracts.UnitRef{{UnitID: id, SpecDigest: u.SpecDigest}}})
	}
	submission := contracts.Submission{SchemaVersion: 1, RequestID: "logs-standing-units", RunID: "logs-standing-units", Units: units, Packages: packages}
	body, _ := json.Marshal(submission)
	request := httptest.NewRequest("POST", "https://controller.invalid/v1/runs", bytes.NewReader(body))
	cert := &x509.Certificate{Subject: pkix.Name{CommonName: "operator"}}
	request.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}, PeerCertificates: []*x509.Certificate{cert}}
	response := httptest.NewRecorder()
	controllerhttp.Handler(f.c).ServeHTTP(response, request)
	if response.Code != 200 {
		t.Fatal(response.Code, response.Body.String())
	}
	managed := controller.ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}
	owner, err := f.c.IssueStandingKaggleCPU(context.Background(), managed, cfg.StandingPlan.request(prepared.standingDigest, 1))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.c.IssueStandingKaggleCPU(context.Background(), managed, cfg.StandingPlan.request(prepared.standingDigest, 2)); err != nil {
		t.Fatal("later ordinal fixture", err)
	}
	original, err := renderStandingCPU(prepared.cfg, 1)
	if err != nil {
		t.Fatal(err)
	}
	owner.Execution = &kaggle.Ref{Owner: original.HTTP.Owner, Slug: original.HTTP.Slug, Version: 7, Private: true}
	owner.Input = &kaggle.Ref{Owner: original.InputStaging.Dataset.Owner, Slug: original.InputStaging.Dataset.Slug, Version: 1, Private: true}
	owner.PreparedSource = &contracts.Artifact{Digest: contracts.Hash([]byte("inert source descriptor")), Size: 22}
	source := cpuManagedLogSource(f.c, []*cpuServiceEntry{{prepared: prepared}})
	provider, err := source(context.Background(), owner)
	if err != nil {
		t.Fatal(err)
	}
	_, err = provider.ReadLogs(context.Background(), *owner.Execution, func(kaggle.CPULogEntry) error { return nil })
	if err != nil || calls.Load() != 1 {
		t.Fatal(err, calls.Load())
	}
	changed := *prepared
	changed.standingDigest = strings.Repeat("f", 64)
	if _, err = cpuManagedLogSource(f.c, []*cpuServiceEntry{{prepared: &changed}})(context.Background(), owner); !errors.Is(err, controller.ErrManagedUnavailable) || calls.Load() != 1 {
		t.Fatal("foreign standing approval touched provider", err, calls.Load())
	}
}
