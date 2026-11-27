package kaggle

import (
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func cpuFixture(t *testing.T) (SubmissionIntent, ProvisionedCPUInput, PreparedSource) {
	t.Helper()
	now := time.Now().UTC()
	profile := contracts.KaggleCPUProfile{SchemaVersion: 1, ID: "cpu4", Revision: 1, Capacity: contracts.ResourceVector{CPUMilli: 4000, MemoryBytes: 1 << 30, SpoolBytes: 128 << 20}, MaxSessionSeconds: 3600, GOARCH: "amd64", ISABaseline: "v1"}
	allocation := contracts.Allocation{Resources: contracts.ResourceVector{CPUMilli: 250, MemoryBytes: 64 << 20, SpoolBytes: 8 << 20}}
	u := contracts.Unit{SchemaVersion: 1, UnitID: "one", SpecDigest: contracts.Hash([]byte("one")), Operation: "synthetic-v1", Runtime: "synthetic-v1", Validator: "synthetic-v1"}
	unit := contracts.UnitRef{UnitID: u.UnitID, SpecDigest: u.SpecDigest}
	pkg := contracts.Package{SchemaVersion: 1, PackageID: "package", Units: []contracts.UnitRef{unit}}
	pd, _ := contracts.Digest(pkg)
	a := contracts.Assignment{SchemaVersion: 1, AssignmentID: "assignment", RunID: "run", WorkerID: "worker", SessionID: "session", PackageDigest: pd, Units: []contracts.UnitRef{unit}, Runtime: u.Runtime, Profile: "small", PolicyRevision: 1, Allocation: allocation, StopNewUnitsAt: now.Add(time.Minute), TerminateAt: now.Add(2 * time.Minute), HandoffDeadline: now.Add(3 * time.Minute)}
	ad, _ := contracts.Digest(a)
	budget := contracts.HostBudget{SchemaVersion: 1, PolicyRevision: 1, Approval: contracts.HostApproval{HostID: "host", WorkerID: "worker", MaxAssignments: 2, Limits: contracts.ResourceVector{CPUMilli: 1000, MemoryBytes: 512 << 20, SpoolBytes: 64 << 20}}, Profiles: []contracts.ResourceProfile{{ID: "small", Conservative: true, Allocation: allocation}}}
	artifact := contracts.Artifact{Digest: contracts.Hash(nil), MediaType: "application/octet-stream"}
	b := contracts.FiniteBundle{SchemaVersion: 1, BundleID: "bundle", WorkerID: a.WorkerID, SessionID: a.SessionID, HostID: "host", ExportRevision: 1, Members: []contracts.FiniteMember{{AssignmentDigest: ad, Work: contracts.Work{SchemaVersion: 1, Assignment: &a, Package: &pkg, Units: []contracts.Unit{u}, Budget: &budget}}}, RuntimeRefs: []contracts.FiniteRuntimeRef{{Runtime: u.Runtime, GOOS: "linux", GOARCH: "amd64", ISABaseline: "v1", Executable: artifact}}, Blobs: []contracts.Artifact{artifact}, KaggleCPU: &contracts.KaggleCPUSession{Profile: profile, OwnerID: "managed-owner", IssuedAt: now}}
	digest, _ := contracts.Digest(b)
	plan := StagePlan{Key: "input-key", Bundle: contracts.FiniteBundleEnvelope{BundleDigest: digest, Bundle: b}, WorkersPerSession: 1}
	if e := ValidateCPUStagePlan(plan); e != nil {
		t.Fatal(e)
	}
	profileDigest, _ := contracts.Digest(profile)
	input := ProvisionedCPUInput{Ref: Ref{Owner: "inputs", Slug: "private-data", Version: 3, Private: true}, BundleDigest: digest, ProfileDigest: profileDigest, Inventory: b.Blobs}
	intent := SubmissionIntent{Key: "submission-key", Stage: plan, Input: input.Ref}
	binding, e := CPUInputBinding(plan, input, intent.Key)
	if e != nil {
		t.Fatal(e)
	}
	binding.PublicationPrefix = "compact"
	source, e := BindCPUPreparedSource(binding, "print('inert protocol fixture, never executed')\n")
	if e != nil {
		t.Fatal(e)
	}
	return intent, input, source
}
func cpuConfig(server *httptest.Server, input *ProvisionedCPUInput, source PreparedSource) CPUHTTPConfig {
	return CPUHTTPConfig{Endpoint: server.URL, Client: server.Client(), Authorize: func(r *http.Request) error { r.Header.Set("Authorization", "Bearer fake-memory-only"); return nil }, QualifiedInput: input, Source: source, MaxSourceBytes: MaxPreparedSourceBytes, MaxOutputBytes: 1 << 20, Owner: "owner", Slug: "planned-private", Internet: false}
}
func cpuJSON(t *testing.T, w http.ResponseWriter, v any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	if e := json.NewEncoder(w).Encode(v); e != nil {
		t.Error(e)
	}
}
func cpuCorrelated(source PreparedSource, version int64) cpuKernelResponse {
	yes, no := true, false
	return cpuKernelResponse{Metadata: &cpuMetadata{ID: 99, Ref: "owner/planned-private", CurrentVersionNumber: &version, IsPrivate: &yes, EnableGPU: &no, EnableTPU: &no, EnableInternet: &no, DatasetDataSources: []string{"inputs/private-data"}}, Blob: &cpuKernelBlob{Source: source.Text, Language: "python", KernelType: "script"}}
}
func TestCPUHTTPExactSourceCapFitsStrictKernelEnvelope(t *testing.T) {
	for _, escaped := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "JSON-escaped-controls"}[escaped], func(t *testing.T) {
			intent, input, base := cpuFixture(t)
			stamp, e := BindCPUPreparedSource(base.Binding, "")
			if e != nil {
				t.Fatal(e)
			}
			remaining := MaxPreparedSourceBytes - len(stamp.Text)
			body := strings.Repeat("x", remaining)
			if escaped {
				pattern := "\x00\"\\\n"
				body = strings.Repeat(pattern, remaining/len(pattern)) + strings.Repeat("x", remaining%len(pattern))
			}
			source, e := BindCPUPreparedSource(base.Binding, body)
			if e != nil || len(source.Text) != MaxPreparedSourceBytes {
				t.Fatal("fixture raw bound", len(source.Text), e)
			}
			response := cpuCorrelated(source, 7)
			encoded, _ := json.Marshal(response)
			if len(encoded) <= contracts.MaxMetadataBytes {
				t.Fatal("fixture failed to cross old envelope bound")
			}
			var saves atomic.Int64
			var mode atomic.Int64
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/SaveKernel"):
					saves.Add(1)
					cpuJSON(t, w, map[string]any{"ref": "owner/planned-private", "versionNumber": 7, "kernelId": 99})
				case strings.HasSuffix(r.URL.Path, "/GetKernel"):
					copy := response
					blob := *response.Blob
					metadata := *response.Metadata
					copy.Blob = &blob
					copy.Metadata = &metadata
					if mode.Load() == 1 {
						copy.Blob.Source += "x"
					}
					if mode.Load() == 2 {
						copy.Metadata.Title = strings.Repeat("m", contracts.MaxMetadataBytes)
					}
					cpuJSON(t, w, copy)
				case strings.HasSuffix(r.URL.Path, "/GetKernelSessionStatus"):
					cpuJSON(t, w, map[string]any{"status": "COMPLETE", "failureMessage": strings.Repeat("m", contracts.MaxMetadataBytes)})
				default:
					http.Error(w, "unexpected", 500)
				}
			}))
			defer server.Close()
			cfg := cpuConfig(server, &input, source)
			provider, e := NewCPUHTTP(cfg)
			if e != nil {
				t.Fatal(e)
			}
			result, e := provider.Submit(context.Background(), intent)
			if e != nil || result.Disposition != Found || result.Execution == nil || saves.Load() != 1 {
				t.Fatal("accepted source could not correlate", result, e)
			}
			cfg.KnownExecution = result.Execution
			provider, e = NewCPUHTTP(cfg)
			if e != nil {
				t.Fatal(e)
			}
			result, e = provider.ResolveSubmission(context.Background(), intent)
			if e != nil || result.Disposition != Found || saves.Load() != 1 {
				t.Fatal("bounded exact resolve failed", result, e)
			}
			for _, invalid := range []int64{1, 2} {
				mode.Store(invalid)
				result, e = provider.ResolveSubmission(context.Background(), intent)
				if e == nil || result.Disposition != Unknown || result.Execution != nil || saves.Load() != 1 {
					t.Fatal("oversized raw source/metadata accepted", result, e)
				}
			}
			if _, e = provider.Observe(context.Background(), *cfg.KnownExecution); e == nil {
				t.Fatal("unrelated status metadata cap relaxed")
			}
			cfg.Source.Text += "x"
			cfg.Source.SHA256 = contracts.Hash([]byte(cfg.Source.Text))
			if _, e = NewCPUHTTP(cfg); e == nil {
				t.Fatal("over-cap raw source admitted before Save")
			}
		})
	}
	for _, raw := range []string{`{"blob":{"source":"x","source":"y"}}`, `{"blob":{"source":"x","unknown":true}}`, `{"blob":{"source":"x"}} {}`, `{"blob":{"source":null}}`, strings.Repeat(" ", 6*MaxPreparedSourceBytes+contracts.MaxMetadataBytes+1)} {
		var response cpuKernelResponse
		if e := decodeCPUKernel(strings.NewReader(raw), &response, MaxPreparedSourceBytes); e == nil {
			t.Fatal("malformed/duplicate/unknown/trailing/oversized envelope accepted")
		}
	}
}
func TestCPUHTTPMalformedErrorBodyRetainsTypedRemoteOrigin(t *testing.T) {
	intent, input, source := cpuFixture(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "2")
		http.Error(w, "not JSON: remote throttle", http.StatusTooManyRequests)
	}))
	defer server.Close()
	cfg := cpuConfig(server, &input, source)
	provider, e := NewCPUHTTP(cfg)
	if e != nil {
		t.Fatal(e)
	}
	result, e := provider.Submit(context.Background(), intent)
	var remote *CPUHTTPError
	var malformed *json.SyntaxError
	if !errors.As(e, &remote) || remote.Status != 429 || remote.RetryAfter != 2*time.Second || result.RetryAfter != 2*time.Second || !errors.As(e, &malformed) || remote.Unwrap() != malformed || result.Disposition != Unknown || result.Execution != nil {
		t.Fatal("HTTP body failure escaped its remote origin", result, e)
	}
	unexpected := errors.New("unrelated local failure")
	if !errors.Is(errors.Join(remote, unexpected), unexpected) {
		t.Fatal("outer joined local failure lost")
	}
}
func TestCPUHTTPRemoteRetryAfterPropagatesThroughExistingResults(t *testing.T) {
	for _, operation := range []string{"post-save-correlation", "resolve", "observe"} {
		t.Run(operation, func(t *testing.T) {
			intent, input, source := cpuFixture(t)
			var saves atomic.Int64
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/SaveKernel") {
					saves.Add(1)
					cpuJSON(t, w, map[string]any{"ref": "owner/planned-private", "versionNumber": 7, "kernelId": 99})
					return
				}
				w.Header().Set("Retry-After", "60")
				http.Error(w, "remote throttle, not JSON", 429)
			}))
			defer server.Close()
			cfg := cpuConfig(server, &input, source)
			ref := Ref{Owner: cfg.Owner, Slug: cfg.Slug, Version: 7, Private: true}
			cfg.KnownExecution = &ref
			provider, e := NewCPUHTTP(cfg)
			if e != nil {
				t.Fatal(e)
			}
			var retry time.Duration
			switch operation {
			case "post-save-correlation":
				result, err := provider.Submit(context.Background(), intent)
				e = err
				retry = result.RetryAfter
				if result.CandidateExecution == nil || result.CandidateExecution.Version != 7 || result.Execution != nil || result.Disposition != Unknown || saves.Load() != 1 {
					t.Fatal("exact ambiguous candidate changed", result, err)
				}
			case "resolve":
				result, err := provider.ResolveSubmission(context.Background(), intent)
				e = err
				retry = result.RetryAfter
				if result.Execution != nil || result.Disposition != Unknown || saves.Load() != 0 {
					t.Fatal("recovery repushed or fabricated evidence", result, err)
				}
			case "observe":
				result, err := provider.Observe(context.Background(), ref)
				e = err
				retry = result.RetryAfter
				if result.Terminal || result.Execution != ref {
					t.Fatal("status invented terminal proof", result, err)
				}
			}
			var remote *CPUHTTPError
			if retry != 60*time.Second || !errors.As(e, &remote) || remote.RetryAfter != retry {
				t.Fatal("remote delay dropped from existing result", retry, e)
			}
		})
	}
}
func TestCPUHTTPExplicitConfigAndStageAuthorityNotAPIFacts(t *testing.T) {
	if _, e := NewCPUHTTP(CPUHTTPConfig{}); e == nil {
		t.Fatal("real endpoint/client/credentials defaulted")
	}
	intent, input, source := cpuFixture(t)
	var calls atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		t.Error("Stage must not query upload/latest readiness")
		http.Error(w, "unexpected", 500)
	}))
	defer server.Close()
	cfg := cpuConfig(server, nil, source)
	p, e := NewCPUHTTP(cfg)
	if e != nil {
		t.Fatal(e)
	}
	stage, e := p.Stage(context.Background(), intent.Stage)
	if !errors.Is(e, ErrAttachmentUnverified) || stage.Ready {
		t.Fatal(stage, e)
	}
	cfg.QualifiedInput = &input
	p, e = NewCPUHTTP(cfg)
	if e != nil {
		t.Fatal(e)
	}
	stage, e = p.Stage(context.Background(), intent.Stage)
	if e != nil || !stage.Ready || stage.Input == nil || *stage.Input != input.Ref || calls.Load() != 0 {
		t.Fatal("local provisioned authority confused with API fact", stage, e)
	}
	if intent.Stage.Validate() == nil {
		t.Fatal("fake Darwin eligibility globally relaxed")
	}
	if p.Kind() == FakeNativeDarwin {
		t.Fatal("CPU protocol enabled fake dispatch")
	}
	bad := cfg
	bad.Endpoint = "http://127.0.0.1"
	if _, e = NewCPUHTTP(bad); e == nil {
		t.Fatal("plaintext permitted")
	}
	bad = cfg
	bad.Source.SHA256 = contracts.Hash([]byte("mutated"))
	if _, e = NewCPUHTTP(bad); e == nil {
		t.Fatal("unbound prepared source accepted")
	}
}
func TestCPUHTTPSubmitPinnedWireAndExactResolve(t *testing.T) {
	intent, input, source := cpuFixture(t)
	var saves, gets atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer fake-memory-only" {
			t.Error("wrong method/auth")
		}
		switch r.URL.Path {
		case "/v1/kernels.KernelsApiService/SaveKernel":
			saves.Add(1)
			var req cpuSaveRequest
			if e := contracts.Decode(r.Body, &req); e != nil {
				t.Error(e)
			}
			if req.Slug != "owner/planned-private" || !req.IsPrivate || req.EnableGPU || req.EnableTPU || req.EnableInternet || req.Text != source.Text || len(req.DatasetDataSources) != 1 || req.DatasetDataSources[0] != "inputs/private-data" || req.SessionTimeoutSeconds != 3600 {
				t.Error("not explicit private CPU/source/input policy", req)
			}
			version := int64(7)
			cpuJSON(t, w, cpuSaveResponse{Ref: req.Slug, VersionNumber: &version, KernelID: 99})
		case "/v1/kernels.KernelsApiService/GetKernel":
			gets.Add(1)
			var req cpuVersionRequest
			if e := contracts.Decode(r.Body, &req); e != nil {
				t.Error(e)
			}
			if req.VersionLabel != "v7" || req.UserName != "owner" || req.KernelSlug != "planned-private" {
				t.Error("latest or foreign correlation", req)
			}
			cpuJSON(t, w, cpuCorrelated(source, 7))
		default:
			t.Error("unexpected endpoint", r.URL.Path)
			http.Error(w, "unexpected", 500)
		}
	}))
	defer server.Close()
	cfg := cpuConfig(server, &input, source)
	p, e := NewCPUHTTP(cfg)
	if e != nil {
		t.Fatal(e)
	}
	result, e := p.Submit(context.Background(), intent)
	if e != nil || result.Disposition != Found || result.Execution == nil || result.Execution.Version != 7 || saves.Load() != 1 || gets.Load() != 1 {
		t.Fatal(result, e)
	}
	unresolved, e := p.ResolveSubmission(context.Background(), intent)
	if !errors.Is(e, ErrSubmissionUnresolved) || unresolved.Disposition != Unknown || saves.Load() != 1 || gets.Load() != 1 {
		t.Fatal("latest lookup inferred recovery", unresolved, e)
	}
	cfg.KnownExecution = result.Execution
	recovered, e := NewCPUHTTP(cfg)
	if e != nil {
		t.Fatal(e)
	}
	result, e = recovered.ResolveSubmission(context.Background(), intent)
	if e != nil || result.Disposition != Found || saves.Load() != 1 || gets.Load() != 2 {
		t.Fatal("exact recovered candidate not checked", result, e)
	}
}
func TestCPUHTTPAmbiguousSaveAndWrongCorrelationNeverRepush(t *testing.T) {
	for _, mode := range []string{"429", "lost-response", "missing-version", "dropped-input", "public", "wrong-version", "wrong-source", "accelerator-shape", "omitted-false-flags"} {
		t.Run(mode, func(t *testing.T) {
			intent, input, source := cpuFixture(t)
			var saves atomic.Int64
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/kernels.KernelsApiService/SaveKernel":
					saves.Add(1)
					if mode == "lost-response" {
						connection, _, e := w.(http.Hijacker).Hijack()
						if e != nil {
							t.Error(e)
							return
						}
						connection.Close()
						return
					}
					if mode == "429" {
						w.WriteHeader(429)
						cpuJSON(t, w, map[string]string{"message": "ambiguous"})
						return
					}
					v := int64(7)
					reply := cpuSaveResponse{Ref: "owner/planned-private", VersionNumber: &v, KernelID: 99}
					if mode == "missing-version" {
						reply.VersionNumber = nil
					}
					if mode == "dropped-input" {
						reply.InvalidDatasetSources = []string{"inputs/private-data"}
					}
					cpuJSON(t, w, reply)
				case "/v1/kernels.KernelsApiService/GetKernel":
					reply := cpuCorrelated(source, 7)
					switch mode {
					case "public":
						no := false
						reply.Metadata.IsPrivate = &no
					case "wrong-version":
						v := int64(8)
						reply.Metadata.CurrentVersionNumber = &v
					case "wrong-source":
						reply.Blob.Source = "foreign"
					case "accelerator-shape":
						reply.Metadata.MachineShape = "NvidiaTeslaT4"
					case "omitted-false-flags":
						reply.Metadata.EnableGPU = nil
						reply.Metadata.EnableTPU = nil
						reply.Metadata.EnableInternet = nil
					}
					cpuJSON(t, w, reply)
				default:
					t.Error("unexpected endpoint", r.URL.Path)
					http.Error(w, "unexpected", 500)
				}
			}))
			defer server.Close()
			p, e := NewCPUHTTP(cpuConfig(server, &input, source))
			if e != nil {
				t.Fatal(e)
			}
			result, e := p.Submit(context.Background(), intent)
			if e == nil || result.Disposition != Unknown || result.Execution != nil || saves.Load() != 1 {
				t.Fatal(result, e)
			}
			result, _ = p.ResolveSubmission(context.Background(), intent)
			if result.Disposition != Unknown || saves.Load() != 1 {
				t.Fatal("ambiguous submission repushed")
			}
		})
	}
}
func TestCPUHTTPExactStatusAndPartial429Cursor(t *testing.T) {
	intent, input, source := cpuFixture(t)
	var mode atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/kernels.KernelsApiService/GetKernelSessionStatus":
			var request cpuVersionRequest
			contracts.Decode(r.Body, &request)
			if request.VersionLabel != "v7" {
				t.Error("status used latest")
			}
			cpuJSON(t, w, cpuStatusResponse{Status: json.RawMessage(`"COMPLETE"`)})
		case "/v1/kernels.KernelsApiService/ListKernelSessionOutput":
			var request cpuFilesRequest
			contracts.Decode(r.Body, &request)
			if request.VersionLabel != "v7" || request.PageSize != MaxOutputEntries {
				t.Error("unbounded/latest files")
			}
			switch mode.Load() {
			case 0:
				w.Header().Set("Retry-After", "11")
				w.WriteHeader(429)
				cpuJSON(t, w, cpuOutputResponse{Files: []cpuOutputFile{{FileName: "compact/candidates/" + contracts.Hash([]byte("candidate")) + ".json"}}, NextPageToken: "next"})
			case 1:
				w.WriteHeader(410)
				cpuJSON(t, w, cpuOutputResponse{})
			case 2:
				cpuJSON(t, w, cpuOutputResponse{Files: []cpuOutputFile{{FileName: "compact/bundle.json"}, {FileName: "../escape"}}, NextPageToken: "must-not-advance"})
			}
		default:
			t.Error("unexpected endpoint", r.URL.Path)
		}
	}))
	defer server.Close()
	p, e := NewCPUHTTP(cpuConfig(server, &input, source))
	if e != nil {
		t.Fatal(e)
	}
	ref := Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}
	status, e := p.Status(context.Background(), ref)
	if e != nil || status.Observation.Terminal || string(status.RawStatus) != `"COMPLETE"` || status.Observation.BundleDigest != intent.Stage.Bundle.BundleDigest {
		t.Fatal("raw status became exit proof", status, e)
	}
	page, e := p.ListOutputs(context.Background(), ref, "")
	var limited *CPUHTTPError
	if !errors.As(e, &limited) || limited.Status != 429 || len(page.Entries) != 1 || page.Cursor != "next" || page.Complete || page.RetryAfter != 11*time.Second {
		t.Fatal("valid siblings lost on rate limit", page, e)
	}
	mode.Store(1)
	page, e = p.ListOutputs(context.Background(), ref, "expired")
	if !errors.Is(e, ErrCursorExpired) || page.Complete || page.Cursor != "" {
		t.Fatal("expired cursor became complete", page, e)
	}
	mode.Store(2)
	page, e = p.ListOutputs(context.Background(), ref, "current")
	if e == nil || len(page.Entries) != 1 || page.Cursor != "current" {
		t.Fatal("corrupt later entry lost good prefix", page, e)
	}
}
func TestCPUHTTPLiteralSessionOutputPathsWithoutLengths(t *testing.T) {
	_, input, source := cpuFixture(t)
	hash := contracts.Hash([]byte("same basename, distinct logical directories"))
	var calls atomic.Int64
	var server *httptest.Server
	server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path == "/v1/kernels.KernelsApiService/ListKernelFiles" {
			// Actual UI listing shape: duplicate basenames and sizes that are not
			// the 51-byte synthetic payloads. It must never be used for transport.
			w.Write([]byte(`{"files":[
				{"name":"canary.txt","size":893,"creationDate":"9:42 pm, Friday 27 November 2026 UTC"},
				{"name":"canary.txt","size":893,"creationDate":"9:42 pm, Friday 27 November 2026 UTC"},
				{"name":"diagnostic.json","size":906,"creationDate":"9:42 pm, Friday 27 November 2026 UTC"}
			]}`))
			t.Error("UI inventory used instead of session output paths")
			return
		}
		if r.URL.Path != "/v1/kernels.KernelsApiService/ListKernelSessionOutput" {
			t.Error("inventory URL/log fetched", r.URL.Path)
			http.Error(w, "unexpected", 500)
			return
		}
		var request cpuFilesRequest
		if e := contracts.Decode(r.Body, &request); e != nil {
			t.Error(e)
		}
		if request.UserName != "owner" || request.KernelSlug != "planned-private" || request.VersionLabel != "v7" || request.PageSize != MaxOutputEntries || request.PageToken != "" {
			t.Error("session listing not exact/bounded", request)
		}
		// Literal HTTP JSON: url/fileName and log; NO size or nextPageToken.
		// URLs are deliberately not an alternate transport/cache authority.
		url := server.URL + "/must-not-use?signature=fake"
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"files":[
			{"url":"` + url + `","fileName":"compact/candidates/` + hash + `.json"},
			{"url":"` + url + `","fileName":"compact/finals/` + hash + `.json"},
			{"url":"` + url + `","fileName":"outside/log.txt"}
		],"log":"provider log is not finite publication"}`))
	}))
	defer server.Close()
	provider, e := NewCPUHTTP(cpuConfig(server, &input, source))
	if e != nil {
		t.Fatal(e)
	}
	page, e := provider.ListOutputs(context.Background(), Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}, "")
	if e != nil || len(page.Entries) != 2 || page.Cursor != "" || page.Complete || calls.Load() != 1 {
		t.Fatal("literal session inventory lost or fabricated completion", page, e)
	}
	for i, kind := range []string{"candidates", "finals"} {
		if page.Entries[i].Path != kind+"/"+hash+".json" || page.Entries[i].Size != nil {
			t.Fatal("basename conflation or invented payload size", page.Entries)
		}
	}
}
func TestCPUHTTPReservedHousekeepingUnknownIsNotZero(t *testing.T) {
	zero, one, negative := int64(0), int64(1), int64(-1)
	for _, size := range []*int64{nil, &zero} {
		if !cpuHousekeeping(".hermes-publication.lock", size) {
			t.Fatal("exact reserved lock rejected", size)
		}
	}
	for _, size := range []*int64{&one, &negative} {
		if cpuHousekeeping(".hermes-publication.lock", size) {
			t.Fatal("known invalid/nonzero lock ignored", *size)
		}
	}
	digest := contracts.Hash([]byte("pending logical path"))
	for _, size := range []*int64{nil, &zero, &one} {
		if !cpuHousekeeping("pending/"+digest, size) {
			t.Fatal("exact pending path not ignored")
		}
	}
	for _, name := range []string{".unknown", ".hermes-publication.lock/extra", "pending/not-a-digest", "pending/" + digest + "/extra", "pending/" + strings.ToUpper(digest)} {
		if cpuHousekeeping(name, nil) {
			t.Fatal("arbitrary housekeeping path ignored", name)
		}
	}
}
func TestCPUHTTPSessionInventoryDuplicatesAndBounds(t *testing.T) {
	_, input, source := cpuFixture(t)
	for _, mode := range []string{"duplicate", "entry-bound", "cursor-bound"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/kernels.KernelsApiService/ListKernelSessionOutput" {
					t.Error("wrong inventory endpoint", r.URL.Path)
				}
				result := cpuOutputResponse{Files: []cpuOutputFile{{FileName: "compact/bundle.json"}}, NextPageToken: "must-not-advance"}
				switch mode {
				case "duplicate":
					result.Files = append(result.Files, cpuOutputFile{FileName: "compact/bundle.json"})
				case "entry-bound":
					result.Files = make([]cpuOutputFile, MaxOutputEntries+1)
				case "cursor-bound":
					result.NextPageToken = strings.Repeat("x", 4097)
				}
				cpuJSON(t, w, result)
			}))
			defer server.Close()
			provider, e := NewCPUHTTP(cpuConfig(server, &input, source))
			if e != nil {
				t.Fatal(e)
			}
			page, e := provider.ListOutputs(context.Background(), Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}, "retained")
			if e == nil || page.Complete {
				t.Fatal("invalid inventory accepted", page, e)
			}
			if mode == "duplicate" && (len(page.Entries) != 1 || page.Entries[0].Size != nil || page.Cursor != "retained") {
				t.Fatal("duplicate lost good prefix or advanced cursor", page)
			}
		})
	}
}
func TestCPUHTTPFreshSignedURLNoAuthLeakAndCancellation(t *testing.T) {
	_, input, source := cpuFixture(t)
	var downloads atomic.Int64
	stopped := make(chan struct{}, 2)
	sink := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downloads.Add(1)
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Error("API credentials leaked to signed URL")
		}
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		stopped <- struct{}{}
	}))
	defer sink.Close()
	var urls atomic.Int64
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/kernels.KernelsApiService/DownloadKernelOutput" || r.Header.Get("Authorization") != "Bearer fake-memory-only" {
			t.Error("unexpected/unauthorized RPC", r.URL.Path)
		}
		var req struct {
			OwnerSlug     string `json:"ownerSlug"`
			KernelSlug    string `json:"kernelSlug"`
			FilePath      string `json:"filePath"`
			VersionNumber int64  `json:"versionNumber"`
		}
		if e := contracts.Decode(r.Body, &req); e != nil {
			t.Error(e)
		}
		if req.VersionNumber != 7 || req.FilePath != "compact/blobs/"+contracts.Hash([]byte("result")) {
			t.Error("download not exact")
		}
		n := urls.Add(1)
		w.Header().Set("Location", sink.URL+"/content?signature=fresh")
		if n == 2 {
			w.WriteHeader(301)
		} else {
			w.WriteHeader(302)
		}
	}))
	defer api.Close()
	cfg := cpuConfig(api, &input, source)
	cfg.DownloadOrigins = []string{sink.URL}
	p, e := NewCPUHTTP(cfg)
	if e != nil {
		t.Fatal(e)
	}
	ref := Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}
	for n := 0; n < 2; n++ {
		ctx, cancel := context.WithCancel(context.Background())
		reader, e := p.OpenOutput(ctx, ref, "blobs/"+contracts.Hash([]byte("result")))
		if e != nil {
			t.Fatal(e)
		}
		cancel()
		_, e = reader.Read(make([]byte, 1))
		reader.Close()
		if e == nil {
			t.Fatal("cancelled stream remained readable")
		}
		select {
		case <-stopped:
		case <-time.After(time.Second):
			t.Fatal("network IO not closed on cancellation")
		}
	}
	if urls.Load() != 2 || downloads.Load() != 2 {
		t.Fatal("signed URL cache prevented refresh")
	}
	cfg.DownloadOrigins = nil
	p, e = NewCPUHTTP(cfg)
	if e != nil {
		t.Fatal(e)
	}
	if reader, e := p.OpenOutput(context.Background(), ref, "blobs/"+contracts.Hash([]byte("result"))); e == nil {
		reader.Close()
		t.Fatal("unapproved download host followed")
	}
	if _, e = p.OpenOutput(context.Background(), ref, "../foreign"); e == nil {
		t.Fatal("unsafe output path fetched")
	}
}
func TestCPUHTTPOutputStreamIsBoundedWithoutProviderSHA(t *testing.T) {
	_, input, source := cpuFixture(t)
	sink := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		w.Write([]byte("more-than-approved"))
	}))
	defer sink.Close()
	api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", sink.URL+"/fresh")
		w.WriteHeader(302)
	}))
	defer api.Close()
	cfg := cpuConfig(api, &input, source)
	cfg.DownloadOrigins = []string{sink.URL}
	cfg.MaxOutputBytes = 4
	p, e := NewCPUHTTP(cfg)
	if e != nil {
		t.Fatal(e)
	}
	reader, e := p.OpenOutput(context.Background(), Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}, "blobs/"+contracts.Hash([]byte("result")))
	if e != nil {
		t.Fatal(e)
	}
	defer reader.Close()
	body, e := io.ReadAll(reader)
	if e == nil || len(body) > 5 {
		t.Fatal("unbounded signed stream accepted", len(body), e)
	}
}
func TestCPUHTTPCompactPrefixListsLogicalNamesAndOpensExactSavedPaths(t *testing.T) {
	for _, prefix := range []string{"compact", "nested/compact", "blobs"} {
		t.Run(prefix, func(t *testing.T) {
			_, input, source := cpuFixture(t)
			binding := source.Binding
			var e error
			binding.PublicationPrefix, e = CPUOutputPrefix("/kaggle/working", "/kaggle/working/"+prefix)
			if e != nil {
				t.Fatal(e)
			}
			source, e = BindCPUPreparedSource(binding, "print('inert')\n")
			if e != nil {
				t.Fatal(e)
			}
			hash := contracts.Hash([]byte("result"))
			logical := []string{"bundle.json", "candidates/" + hash + ".json", "finals/" + hash + ".json", "blobs/" + hash}
			var requested []string
			sink := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "" {
					t.Error("signed auth leak")
				}
				w.Write([]byte("verified by ordinary downstream ingress"))
			}))
			defer sink.Close()
			api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/kernels.KernelsApiService/ListKernelSessionOutput":
					files := []cpuOutputFile{}
					for _, name := range logical {
						files = append(files, cpuOutputFile{FileName: prefix + "/" + name})
					}
					files = append(files, cpuOutputFile{FileName: prefix + "/.hermes-publication.lock"}, cpuOutputFile{FileName: prefix + "/pending/" + contracts.Hash([]byte("finished"))}, cpuOutputFile{FileName: prefix + "/pending/" + contracts.Hash([]byte("interrupted"))}, cpuOutputFile{FileName: prefix + "-other/finals/" + hash + ".json"}, cpuOutputFile{FileName: "outside/log.txt"})
					w.Header().Set("Retry-After", "9")
					w.WriteHeader(429)
					cpuJSON(t, w, cpuOutputResponse{Files: files, NextPageToken: "next-page"})
				case "/v1/kernels.KernelsApiService/DownloadKernelOutput":
					var request struct {
						OwnerSlug     string `json:"ownerSlug"`
						KernelSlug    string `json:"kernelSlug"`
						FilePath      string `json:"filePath"`
						VersionNumber int64  `json:"versionNumber"`
					}
					if e := contracts.Decode(r.Body, &request); e != nil {
						t.Error(e)
					}
					if request.VersionNumber != 7 {
						t.Error("unbound version")
					}
					requested = append(requested, request.FilePath)
					w.Header().Set("Location", sink.URL+"/fresh")
					w.WriteHeader(302)
				default:
					t.Error("unexpected endpoint", r.URL.Path)
					http.Error(w, "unexpected", 500)
				}
			}))
			defer api.Close()
			cfg := cpuConfig(api, &input, source)
			cfg.DownloadOrigins = []string{sink.URL}
			p, e := NewCPUHTTP(cfg)
			if e != nil {
				t.Fatal(e)
			}
			ref := Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}
			page, e := p.ListOutputs(context.Background(), ref, "")
			var limited *CPUHTTPError
			if !errors.As(e, &limited) || limited.Status != 429 || len(page.Entries) != len(logical) || page.Cursor != "next-page" || page.Complete {
				t.Fatal("prefix/housekeeping pinned or lost page", page, e)
			}
			for i, entry := range page.Entries {
				if entry.Path != logical[i] || entry.Size != nil {
					t.Fatal("raw saved path leaked to collector", entry.Path)
				}
				reader, e := p.OpenOutput(context.Background(), ref, entry.Path)
				if e != nil {
					t.Fatal(e)
				}
				io.Copy(io.Discard, reader)
				reader.Close()
			}
			// These same normalized names are used by collector on-demand final
			// dependencies; the prefix is prepended once, even prefix=blobs.
			if len(requested) != len(logical) {
				t.Fatal("housekeeping/outside files opened", requested)
			}
			for i, name := range requested {
				if name != prefix+"/"+logical[i] {
					t.Fatal("incorrect dependency-open mapping", name)
				}
			}
			for _, name := range []string{"../blobs/" + hash, prefix + "/candidates/" + hash + ".json", "pending/" + hash, ".hermes-publication.lock", "logs/log.txt"} {
				if reader, e := p.OpenOutput(context.Background(), ref, name); e == nil {
					reader.Close()
					t.Fatal("non-logical/double-prefixed path accepted", name)
				}
			}
		})
	}
}
func TestCPUHTTPRejectsUnknownInsideCompactAndBindsPrefix(t *testing.T) {
	intent, input, source := cpuFixture(t)
	hash := contracts.Hash([]byte("result"))
	for _, name := range []string{"compact/pending/not-a-hash", "compact/log.txt", "compact/blobs/" + strings.ToUpper(hash), "compact/finals/" + hash + ".json/extra"} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				cpuJSON(t, w, cpuOutputResponse{Files: []cpuOutputFile{{FileName: "compact/bundle.json"}, {FileName: name}}, NextPageToken: "unsafe-advance"})
			}))
			defer server.Close()
			p, e := NewCPUHTTP(cpuConfig(server, &input, source))
			if e != nil {
				t.Fatal(e)
			}
			page, e := p.ListOutputs(context.Background(), Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}, "old")
			if e == nil || len(page.Entries) != 1 || page.Cursor != "old" {
				t.Fatal("unknown compact file ignored or skipped prefix", page, e)
			}
		})
	}
	for _, roots := range [][2]string{{"/working", "/working"}, {"/working", "/working-other/compact"}, {"/working/.", "/working/compact"}, {"working", "/working/compact"}, {"/working", "/working/../outside"}} {
		if _, e := CPUOutputPrefix(roots[0], roots[1]); e == nil {
			t.Fatal("noncanonical/adjacent root accepted", roots)
		}
	}
	modified := source
	modified.Binding.PublicationPrefix = "other"
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("tampered binding reached network") }))
	defer server.Close()
	p, e := NewCPUHTTP(cpuConfig(server, &input, modified))
	if e != nil {
		t.Fatal(e)
	}
	if _, e = p.Submit(context.Background(), intent); e == nil {
		t.Fatal("prefix changed independently of immutable source stamp")
	}
}
func TestCPUHTTPRedirectNeverForwardsAPIAuth(t *testing.T) {
	_, input, source := cpuFixture(t)
	var leaked atomic.Int64
	sink := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { leaked.Add(1) }))
	defer sink.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Header().Set("Location", sink.URL); w.WriteHeader(302) }))
	defer server.Close()
	p, e := NewCPUHTTP(cpuConfig(server, &input, source))
	if e != nil {
		t.Fatal(e)
	}
	ref := Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}
	if _, e = p.Status(context.Background(), ref); e == nil {
		t.Fatal("redirect accepted")
	}
	if leaked.Load() != 0 {
		t.Fatal("authenticated redirect followed")
	}
	if strings.Contains((&CPUHTTPError{Status: 429}).Error(), "fake-memory-only") {
		t.Fatal("credential in diagnostic")
	}
}
