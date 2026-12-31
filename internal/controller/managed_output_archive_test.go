package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"hermes/internal/controllerclient"
)

type managedArchiveRoundTrip func(*http.Request) (*http.Response, error)

func (f managedArchiveRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type managedArchiveFaultBody struct {
	io.Reader
	closeErr error
}

func (b *managedArchiveFaultBody) Close() error { return b.closeErr }

func managedArchiveRequest(t *testing.T, owner ManagedSession) contracts.OutputArchiveRequest {
	t.Helper()
	unknown := false
	page, err := contracts.SavedOutputsPage(owner.Execution.Owner, owner.Execution.Slug)
	if err != nil {
		t.Fatal(err)
	}
	a := contracts.DownloadAction{Kind: "manual_saved_outputs", OwnerID: owner.ID, BundleID: owner.BundleID, BundleDigest: owner.BundleDigest, PreparedSourceDigest: owner.PreparedSource.Digest, ExecutionOwner: owner.Execution.Owner, ExecutionSlug: owner.Execution.Slug, ExecutionVersion: owner.Execution.Version, ExecutionPrivate: true, NotebookURL: page, Destination: "/operator/private/downloads", InventoryKnown: &unknown, ReasonCode: "operator_requested", HumanState: "outstanding"}
	a.ID = a.Identity()
	return contracts.OutputArchiveRequest{SchemaVersion: 1, Action: a, Limits: contracts.OutputArchiveLimits{SchemaVersion: 1, MaxArchiveBytes: 1 << 20, MaxExpandedBytes: 4 << 20, MaxEntries: 2048, TimeoutSeconds: 10}}
}

func managedArchiveProvider(t *testing.T, owner ManagedSession, payload io.ReadCloser, calls *atomic.Int32) *kaggle.CPUHTTP {
	t.Helper()
	transport := managedArchiveRoundTrip(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		if r.URL.Host == "api.example" {
			if r.Method != "POST" || r.URL.Path != "/v1/kernels.KernelsApiService/DownloadKernelOutput" {
				t.Error("archive performed a non-download provider operation")
			}
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body["ownerSlug"] != owner.Execution.Owner || body["kernelSlug"] != owner.Execution.Slug || body["versionNumber"] != float64(owner.Execution.Version) || len(body) != 3 {
				t.Error("archive request changed original exact version or supplied filepath", err)
			}
			return &http.Response{StatusCode: 302, Header: http.Header{"Location": {"https://downloads.example/synthetic-private-capability"}}, Body: io.NopCloser(strings.NewReader(""))}, nil
		}
		if r.URL.Host != "downloads.example" || r.Method != "GET" || r.Header.Get("Authorization") != "" || r.Header.Get("Accept-Encoding") != "identity" {
			t.Error("archive signed download leaked auth or changed encoding")
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: payload, ContentLength: -1}, nil
	})
	p, err := kaggle.NewCPUHTTP(kaggle.CPUHTTPConfig{Endpoint: "https://api.example", Client: &http.Client{Transport: transport}, Authorize: func(r *http.Request) error { r.Header.Set("Authorization", "synthetic-protected"); return nil }, Owner: owner.Execution.Owner, Slug: owner.Execution.Slug, KnownExecution: owner.Execution, DownloadOrigins: []string{"https://downloads.example"}, MaxSourceBytes: kaggle.MaxPreparedSourceBytes, MaxOutputBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func managedArchivePost(t *testing.T, client *controllerclient.Client, request contracts.OutputArchiveRequest) (*http.Response, error) {
	t.Helper()
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	return client.HTTP.Post(client.URL+"/v1/managed-sessions/"+request.Action.OwnerID+"/output-archive", "application/json", bytes.NewReader(body))
}

func ScenarioManagedOutputArchiveExactMTLSReadOnlyAndCompleteTrailer(t *testing.T, constructors HTTPConstructors) {
	f, owner, _ := drGraph(t)
	request := managedArchiveRequest(t, owner)
	before := encoded(owner)
	var calls atomic.Int32
	raw := "original archive entity bytes, not per-file payload"
	provider := managedArchiveProvider(t, owner, io.NopCloser(strings.NewReader(raw)), &calls)
	setManagedGate(t, f.c, true)
	wire := fcpWire(t, constructors.Approvals(f.c, nil, nil, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { return provider, nil }))
	response, err := managedArchivePost(t, wire.operator, request)
	if err != nil {
		t.Fatal(err)
	}
	body, readErr := io.ReadAll(response.Body)
	closeErr := response.Body.Close()
	if err = errors.Join(readErr, closeErr); err != nil || response.StatusCode != 200 || string(body) != raw || response.Header.Get(contracts.OutputArchivePrefixHeader) != "compact" || response.Trailer.Get(contracts.OutputArchiveCompleteTrailer) != "true" || calls.Load() != 2 {
		t.Fatal("bound original archive did not complete intact", response.StatusCode, calls.Load(), err)
	}
	after, err := f.c.ManagedSession(context.Background(), owner.ID)
	if err != nil || !bytes.Equal(before, encoded(after)) || ingressCount(t, f.c, "ingress_transfers") != 0 {
		t.Fatal("explicit read changed owner or leaked transfer ownership", err)
	}
}

func ScenarioManagedOutputArchiveRejectsUnboundActionBeforeProvider(t *testing.T, constructors HTTPConstructors) {
	for _, field := range []string{"bundle", "source", "version", "slug", "owner", "no-budget"} {
		t.Run(field, func(t *testing.T) {
			f, owner, _ := drGraph(t)
			r := managedArchiveRequest(t, owner)
			switch field {
			case "bundle":
				r.Action.BundleDigest = strings.Repeat("a", 64)
			case "source":
				r.Action.PreparedSourceDigest = strings.Repeat("b", 64)
			case "version":
				r.Action.ExecutionVersion++
			case "slug":
				r.Action.ExecutionSlug = "foreign-notebook"
			case "owner":
				r.Action.ExecutionOwner = "foreign-owner"
			case "no-budget":
				r.Limits.MaxArchiveBytes = 0
			}
			r.Action.NotebookURL, _ = contracts.SavedOutputsPage(r.Action.ExecutionOwner, r.Action.ExecutionSlug)
			r.Action.ID = r.Action.Identity()
			var calls atomic.Int32
			wire := fcpWire(t, constructors.Approvals(f.c, nil, nil, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) {
				calls.Add(1)
				return nil, ErrManagedUnavailable
			}))
			response, err := managedArchivePost(t, wire.operator, r)
			if err != nil {
				t.Fatal(err)
			}
			response.Body.Close()
			if response.StatusCode != 400 && response.StatusCode != 409 || calls.Load() != 0 {
				t.Fatal("unbound archive touched provider", response.StatusCode, calls.Load())
			}
		})
	}
}

func ScenarioManagedOutputArchiveWorkerForbiddenAndNoConfiguredSource(t *testing.T, constructors HTTPConstructors) {
	f, owner, _ := drGraph(t)
	r := managedArchiveRequest(t, owner)
	var calls atomic.Int32
	wire := fcpWire(t, constructors.Approvals(f.c, nil, nil, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) {
		calls.Add(1)
		return nil, ErrManagedUnavailable
	}))
	response, err := managedArchivePost(t, wire.generatedWorker, r)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 403 || calls.Load() != 0 {
		t.Fatal("worker invoked operator retrieval")
	}
	disabled := fcpWire(t, constructors.Approvals(f.c, nil, nil))
	response, err = managedArchivePost(t, disabled.operator, r)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 503 {
		t.Fatal("unconfigured provider was discovered")
	}
}

func ScenarioManagedOutputArchiveCloseFailureNeverCompletesEvenParseableBytes(t *testing.T, constructors HTTPConstructors) {
	f, owner, _ := drGraph(t)
	request := managedArchiveRequest(t, owner)
	var calls atomic.Int32
	provider := managedArchiveProvider(t, owner, &managedArchiveFaultBody{Reader: strings.NewReader("complete-looking archive bytes"), closeErr: errors.New("synthetic-private-capability-close-error")}, &calls)
	wire := fcpWire(t, constructors.Approvals(f.c, nil, nil, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { return provider, nil }))
	response, err := managedArchivePost(t, wire.operator, request)
	if err == nil {
		_, readErr := io.ReadAll(response.Body)
		response.Body.Close()
		if readErr == nil || response.Trailer.Get(contracts.OutputArchiveCompleteTrailer) != "" {
			t.Fatal("provider close failure became successful original archive")
		}
	}
	if err != nil && strings.Contains(err.Error(), "synthetic-private-capability-close-error") {
		t.Fatal("private provider cause leaked to operator")
	}
}
