package kaggle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"hermes/internal/contracts"
)

type cpuStageFixture struct {
	t                           *testing.T
	plan                        StagePlan
	agent                       contracts.Artifact
	manifest                    CPUInputManifest
	journal                     CPUInputCheckpoint
	server                      *httptest.Server
	data                        map[string][]byte
	mu                          sync.Mutex
	starts, puts                []int
	creates, inspections, saves int
	opened                      []*os.File
	saveFailAt                  int
	saveAfterPersist            bool
	fault                       error
	mode                        string
}

func cpuStageNew(t *testing.T) *cpuStageFixture {
	t.Helper()
	intent, _, _ := cpuFixture(t)
	f := &cpuStageFixture{t: t, plan: intent.Stage, data: map[string][]byte{}, fault: errors.New("synthetic protected-journal failure")}
	makeArtifact := func(body string) contracts.Artifact {
		b := []byte(body)
		a := contracts.Artifact{Digest: contracts.Hash(b), Size: int64(len(b)), MediaType: "application/octet-stream"}
		f.data[a.Digest] = b
		return a
	}
	f.agent = makeArtifact("supplied inert agent")
	runtime := makeArtifact("supplied inert runtime")
	input := makeArtifact("supplied input")
	b := f.plan.Bundle.Bundle
	b.RuntimeRefs = append([]contracts.FiniteRuntimeRef(nil), b.RuntimeRefs...)
	b.RuntimeRefs[0].Executable = runtime
	b.Blobs = []contracts.Artifact{runtime, input}
	b.Members[0].Work.Units[0].Inputs = []contracts.Artifact{input}
	f.plan.Bundle.Bundle = b
	f.plan.Bundle.BundleDigest, _ = contracts.Digest(b)
	var err error
	f.manifest, err = BuildCPUInputManifest(f.plan, f.agent)
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(f.manifest)
	f.journal = CPUInputCheckpoint{SchemaVersion: 1, Manifest: contracts.Artifact{Digest: contracts.Hash(encoded), Size: int64(len(encoded)), MediaType: "application/json"}, Dataset: CPUInputDatasetSpec{Owner: "owner", Slug: "automatic-private", Title: "Synthetic inputs", LicenseName: "other"}, Uploads: make([]CPUInputUploadState, len(f.manifest.Files))}
	f.starts = make([]int, len(f.manifest.Files))
	f.puts = make([]int, len(f.manifest.Files))
	f.server = httptest.NewTLSServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.server.Close)
	return f
}
func (f *cpuStageFixture) state() CPUInputCheckpoint {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.journal.Clone()
}
func (f *cpuStageFixture) save(_ context.Context, next CPUInputCheckpoint) (CPUInputCheckpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.saves++
	fail := f.saves == f.saveFailAt
	if fail && !f.saveAfterPersist {
		return f.journal.Clone(), f.fault
	}
	if err := next.ValidateNext(f.journal, f.manifest); err != nil {
		return f.journal.Clone(), err
	}
	f.journal = next.Clone()
	if fail {
		return f.journal.Clone(), f.fault
	}
	return f.journal.Clone(), nil
}
func (f *cpuStageFixture) config() CPUHTTPConfig {
	cfg := cpuConfig(f.server, nil, PreparedSource{})
	manifest := f.manifest
	manifest.Files = append([]CPUInputFile(nil), manifest.Files...)
	cfg.InputStaging = &CPUInputStagingConfig{Agent: f.agent, Dataset: f.journal.Dataset, UploadOrigins: []string{f.server.URL}, Manifest: manifest, Checkpoint: f.state(), SaveCheckpoint: f.save}
	cfg.InputStaging.OpenArtifact = func(ctx context.Context, artifact contracts.Artifact) (*os.File, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		body, ok := f.data[artifact.Digest]
		if !ok || int64(len(body)) != artifact.Size {
			return nil, errors.New("unapproved artifact requested")
		}
		name := filepath.Join(f.t.TempDir(), "catalog-file")
		if err := os.WriteFile(name, body, 0400); err != nil {
			return nil, err
		}
		file, err := os.Open(name)
		if err == nil {
			f.opened = append(f.opened, file)
		}
		return file, err
	}
	return cfg
}
func (f *cpuStageFixture) stage() (StageResult, error) {
	p, err := NewCPUHTTP(f.config())
	if err != nil {
		return StageResult{}, err
	}
	return p.Stage(context.Background(), f.plan)
}
func (f *cpuStageFixture) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	respond := func(value any) { cpuJSON(f.t, w, value) }
	if strings.HasPrefix(r.URL.Path, "/upload/") {
		i, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/upload/"))
		if err != nil || i < 0 || i >= len(f.manifest.Files) {
			w.WriteHeader(400)
			return
		}
		f.puts[i]++
		state := f.journal.Uploads[i]
		if !state.Started || state.Token == "" || state.Complete || state.CreateURL != f.server.URL+r.URL.Path {
			f.t.Error("PUT preceded its durable original handle")
		}
		if r.Method != "PUT" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			f.t.Error("upload inherited API credentials/cookies or wrong method")
		}
		file := f.manifest.Files[i]
		body, err := io.ReadAll(io.LimitReader(r.Body, file.Artifact.Size+1))
		if err != nil || !bytes.Equal(body, f.data[file.Artifact.Digest]) || r.ContentLength != file.Artifact.Size {
			f.t.Error("PUT changed authorized bytes")
		}
		if f.mode == "put-failure" {
			w.WriteHeader(500)
			return
		}
		w.WriteHeader(201)
		return
	}
	if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer fake-memory-only" {
		f.t.Error("API authorization/method changed")
	}
	switch path.Base(r.URL.Path) {
	case "StartBlobUpload":
		var request cpuBlobUploadRequest
		if err := contracts.Decode(r.Body, &request); err != nil {
			f.t.Error(err)
			w.WriteHeader(400)
			return
		}
		i := -1
		for index, file := range f.manifest.Files {
			if path.Base(file.Path) == request.Name {
				i = index
			}
		}
		if i < 0 {
			f.t.Error("unknown manifest filename")
			w.WriteHeader(400)
			return
		}
		f.starts[i]++
		if !f.journal.Uploads[i].Started || f.journal.Uploads[i].Token != "" || f.journal.Uploads[i].Complete {
			f.t.Error("Start preceded durable intent or repeated an old upload")
		}
		if f.mode == "start-ambiguous" {
			io.WriteString(w, `{}`)
			return
		}
		respond(map[string]any{"token": fmt.Sprintf("SYNTHETIC-TOKEN-%d", i), "createUrl": fmt.Sprintf("%s/upload/%d", f.server.URL, i)})
	case "CreateDataset":
		f.creates++
		if !f.journal.DatasetCreateStarted || f.journal.CreateAcknowledged {
			f.t.Error("Create preceded durable intent or repeated acknowledgment")
		}
		for _, upload := range f.journal.Uploads {
			if !upload.Complete {
				f.t.Error("Create preceded completed uploads")
			}
		}
		if f.mode == "create-ambiguous" {
			respond(map[string]any{})
			return
		}
		reply := map[string]any{"ref": "owner/automatic-private", "url": "https://www.kaggle.com/datasets/owner/automatic-private"}
		if strings.HasPrefix(f.mode, "create-observed") {
			reply["ref"], reply["status"] = "/datasets/owner/automatic-private", "Ok"
		}
		switch f.mode {
		case "create-legacy-ref-only", "create-observed-missing-url":
			delete(reply, "url")
		case "create-observed-foreign-url", "create-legacy-foreign-url":
			reply["url"] = "https://www.kaggle.com/datasets/other/automatic-private"
		case "create-observed-empty-url":
			reply["url"] = ""
		case "create-observed-foreign-ref":
			reply["ref"] = "/datasets/other/automatic-private"
		case "create-observed-trailing-ref":
			reply["ref"] = "/datasets/owner/automatic-private/"
		case "create-url-only":
			delete(reply, "ref")
		case "create-url-as-ref":
			reply["ref"] = reply["url"]
		case "create-empty-ref":
			reply["ref"] = ""
		case "create-observed-error":
			reply["error"] = "rejected"
		case "create-observed-tags":
			reply["invalidTags"] = []string{"rejected"}
		}
		respond(reply)
	case "GetDataset":
		if f.mode == "absent" {
			f.inspections++
			w.WriteHeader(http.StatusNotFound)
			respond(map[string]any{})
			return
		}
		if f.mode == "metadata-429" {
			w.Header().Set("Retry-After", "7")
			http.Error(w, "synthetic throttle", 429)
			return
		}
		f.inspections++
		if !f.journal.DatasetCreateStarted {
			f.t.Error("inspection preceded durable original create intent")
		}
		for _, upload := range f.journal.Uploads {
			if !upload.Complete {
				f.t.Error("inspection probed an incomplete upload")
			}
		}
		var request cpuInputDatasetRequest
		if err := contracts.Decode(r.Body, &request); err != nil || request.OwnerSlug != f.journal.Dataset.Owner || request.DatasetSlug != f.journal.Dataset.Slug {
			f.t.Error("metadata inspection changed original dataset identity", err)
		}
		metadata := map[string]any{"id": 9, "ref": "owner/automatic-private", "ownerRef": "owner", "isPrivate": true, "currentVersionNumber": 1, "versions": []any{map[string]any{"versionNumber": 1, "status": "Ready"}}}
		switch f.mode {
		case "omitted-private":
			delete(metadata, "isPrivate")
		case "public":
			metadata["isPrivate"] = false
		case "version-two":
			metadata["currentVersionNumber"] = 2
		case "missing-version-status":
			metadata["versions"] = []any{map[string]any{"versionNumber": 1}}
		case "uppercase-history-status":
			metadata["versions"] = []any{map[string]any{"versionNumber": 1, "status": "READY"}}
		case "lowercase-history-status":
			metadata["versions"] = []any{map[string]any{"versionNumber": 1, "status": "ready"}}
		case "numeric-history-status":
			metadata["versions"] = []any{map[string]any{"versionNumber": 1, "status": 0}}
		case "wrong-owner":
			metadata["ownerRef"] = "other"
		case "wrong-ref":
			metadata["ref"] = "owner/different-input"
		case "not-ready":
			metadata["versions"] = []any{map[string]any{"versionNumber": 1, "status": "Pending"}}
		case "missing-versions":
			delete(metadata, "versions")
		}
		respond(metadata)
	case "GetDatasetStatus":
		f.inspections++
		switch f.mode {
		case "numeric-status":
			respond(map[string]any{"status": 0})
		case "history-case-status":
			respond(map[string]any{"status": "Ready"})
		case "create-observed-not-ready":
			respond(map[string]any{"status": "PENDING"})
		case "opaque-status":
			respond(map[string]any{"status": "future-state"})
		case "missing-status":
			respond(map[string]any{})
		default:
			respond(map[string]any{"status": "READY"})
		}
	case "ListDatasetFiles":
		f.inspections++
		var request cpuInputDatasetFilesRequest
		if err := contracts.Decode(r.Body, &request); err != nil {
			f.t.Error(err)
			w.WriteHeader(400)
			return
		}
		if request.DatasetVersionNumber != 1 || request.PageSize != MaxOutputEntries {
			f.t.Error("listing used latest or unbounded page")
		}
		var files []map[string]any
		next := ""
		begin, end := 0, 1
		if request.PageToken == "" {
			next = "next"
		} else if request.PageToken == "next" {
			begin, end = 1, len(f.manifest.Files)
		} else {
			f.t.Error("unexpected cursor")
		}
		for _, file := range f.manifest.Files[begin:end] {
			entry := map[string]any{"name": file.Path, "totalBytes": file.Artifact.Size}
			if f.mode == "size-mismatch" {
				entry["totalBytes"] = file.Artifact.Size + 1
			}
			if f.mode == "unknown-size" {
				delete(entry, "totalBytes")
			}
			files = append(files, entry)
		}
		switch f.mode {
		case "extra-file":
			files = append(files, map[string]any{"name": "unexpected", "totalBytes": 0})
		case "missing-file":
			files = nil
			next = ""
		case "duplicate-file":
			files = append(files, files[0])
		case "cursor-cycle":
			next = "next"
		}
		respond(map[string]any{"datasetFiles": files, "nextPageToken": next})
	default:
		f.t.Error("unexpected operation")
		w.WriteHeader(404)
	}
}
func cpuStageAssertSingleEffects(t *testing.T, f *cpuStageFixture) {
	t.Helper()
	for i := range f.starts {
		if f.starts[i] > 1 || f.puts[i] > 1 {
			t.Fatalf("effect repeated for file%d: start%d put%d", i, f.starts[i], f.puts[i])
		}
	}
	if f.creates > 1 {
		t.Fatal("dataset creation repeated")
	}
}
func cpuStageAssertClosed(t *testing.T, f *cpuStageFixture) {
	t.Helper()
	for _, file := range f.opened {
		if _, err := file.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatal("owned catalog file was not closed", err)
		}
	}
}

func TestCPUInputStageProposedPrivateV1HappyAndReadOnlyReplay(t *testing.T) {
	f := cpuStageNew(t)
	cfg := f.config()
	p, err := NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// Mutating caller-owned slices after construction cannot change original
	// paths, upload origins or checkpoint progress used by this provider.
	cfg.InputStaging.Manifest.Files[0].Path = "changed"
	cfg.InputStaging.UploadOrigins[0] = "https://other.invalid"
	cfg.InputStaging.Checkpoint.Uploads[0].Started = true
	result, err := p.Stage(context.Background(), f.plan)
	if err != nil || !result.Ready || result.Input == nil || *result.Input != (Ref{Owner: "owner", Slug: "automatic-private", Version: 1, Private: true}) {
		t.Fatal("proposed positive evidence did not stage exact input", result.Ready, err)
	}
	if result.Validate(f.plan) != nil || len(f.opened) != 3 || f.saves != 11 || !f.state().CreateAcknowledged {
		t.Fatal("original progress/ownership counts changed")
	}
	for i := range f.starts {
		if f.starts[i] != 1 || f.puts[i] != 1 {
			t.Fatal("file not transferred exactly once")
		}
	}
	cpuStageAssertClosed(t, f)
	beforeStarts, beforePuts, beforeCreates := append([]int(nil), f.starts...), append([]int(nil), f.puts...), f.creates
	result, err = f.stage()
	if err != nil || !result.Ready || !reflect.DeepEqual(beforeStarts, f.starts) || !reflect.DeepEqual(beforePuts, f.puts) || f.creates != beforeCreates {
		t.Fatal("acknowledged replay repeated effects", err)
	}
}

func TestCPUInputStageCheckpointFailuresAndRestartNeverRepeatEffects(t *testing.T) {
	for _, persisted := range []bool{false, true} {
		for failAt := 1; failAt <= 11; failAt++ {
			t.Run(fmt.Sprintf("save%d/persisted%v", failAt, persisted), func(t *testing.T) {
				f := cpuStageNew(t)
				f.saveFailAt = failAt
				f.saveAfterPersist = persisted
				result, err := f.stage()
				if !errors.Is(err, f.fault) || result.Ready {
					t.Fatal("checkpoint failure was masked", err)
				}
				f.saveFailAt = 0
				_, _ = f.stage() // A fresh snapshot may advance only never-started work.
				cpuStageAssertSingleEffects(t, f)
				cpuStageAssertClosed(t, f)
			})
		}
	}
}

func TestCPUInputStageAmbiguousUploadAndFailedPUTStayUnknown(t *testing.T) {
	for _, mode := range []string{"start-ambiguous", "put-failure"} {
		t.Run(mode, func(t *testing.T) {
			f := cpuStageNew(t)
			f.mode = mode
			result, err := f.stage()
			if !errors.Is(err, ErrCPUInputUnresolved) || result.Ready {
				t.Fatal("ambiguous effect became ready", err)
			}
			beforeStarts, beforePuts, beforeCreates := append([]int(nil), f.starts...), append([]int(nil), f.puts...), f.creates
			checkpoint, saves := f.state(), f.saves
			f.mode = ""
			result, err = f.stage()
			if !errors.Is(err, ErrCPUInputUnresolved) || result.Ready || result.Input != nil || f.inspections != 0 || f.saves != saves || !reflect.DeepEqual(checkpoint, f.state()) || !reflect.DeepEqual(beforeStarts, f.starts) || !reflect.DeepEqual(beforePuts, f.puts) || f.creates != beforeCreates {
				t.Fatal("unknown recovery repeated an effect", err)
			}
			cpuStageAssertClosed(t, f)
		})
	}
}

func TestCPUInputStageSnapshotCannotRepeatAmbiguousEffects(t *testing.T) {
	for _, mode := range []string{"start-ambiguous", "create-ambiguous"} {
		t.Run(mode, func(t *testing.T) {
			f := cpuStageNew(t)
			f.mode = mode
			if mode == "create-ambiguous" {
				// Model a snapshot with all uploads durably completed before this
				// step. Its only new effect may be the one dataset creation.
				f.journal = checkpointCompleteUploads(t, f.state(), f.manifest)
			}
			p, err := NewCPUHTTP(f.config())
			if err != nil {
				t.Fatal(err)
			}
			first, err := p.Stage(context.Background(), f.plan)
			if !errors.Is(err, ErrCPUInputUnresolved) || first.Ready {
				t.Fatal("first ambiguous attempt unexpectedly resolved", err)
			}
			state := f.state()
			// This fake protected journal deliberately permits idempotent saves.
			// Rejection by a stronger callback must not mask stale-provider reuse.
			persisted, err := f.save(context.Background(), state.Clone())
			if err != nil || !reflect.DeepEqual(state, persisted) {
				t.Fatal("fixture journal no longer permits the idempotent save", err)
			}
			if mode == "start-ambiguous" && (f.starts[0] != 1 || f.creates != 0) || mode == "create-ambiguous" && (f.creates != 1 || f.starts[0] != 0) {
				t.Fatal("first step did not exercise its intended single effect")
			}
			saves, inspections := f.saves, f.inspections
			starts, puts, creates := append([]int(nil), f.starts...), append([]int(nil), f.puts...), f.creates
			second, err := p.Stage(context.Background(), f.plan) // SAME provider, not f.stage().
			if err != ErrCPUInputUnresolved || second.Validate(f.plan) != nil || second.Ready || second.Input != nil {
				t.Fatal("used automatic snapshot did not fail closed with bound identity", err)
			}
			if f.saves != saves || f.inspections != inspections || f.creates != creates || !reflect.DeepEqual(starts, f.starts) || !reflect.DeepEqual(puts, f.puts) || !reflect.DeepEqual(state, f.state()) {
				t.Fatal("reusing automatic snapshot called persistence or repeated network effects")
			}
		})
	}
}

type cpuStageCloseBody struct {
	io.ReadCloser
	err error
}

func (b cpuStageCloseBody) Close() error { return errors.Join(b.ReadCloser.Close(), b.err) }
func TestCPUInputStageRetainsHandleBesideCloseFailureBeforeAnyPUT(t *testing.T) {
	f := cpuStageNew(t)
	cfg := f.config()
	base := cfg.Client.Transport
	independent := errors.New("independent response close failure")
	cfg.Client.Transport = cpuInputRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		response, err := base.RoundTrip(r)
		if err == nil && path.Base(r.URL.Path) == "StartBlobUpload" {
			response.Body = cpuStageCloseBody{response.Body, independent}
		}
		return response, err
	})
	p, err := NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	result, err := p.Stage(context.Background(), f.plan)
	state := f.state()
	if !errors.Is(err, independent) || !errors.Is(err, ErrCPUInputUnresolved) || result.Ready || state.Uploads[0].Token == "" || state.Uploads[0].Complete || f.puts[0] != 0 {
		t.Fatal("known handle lost or PUT ran despite close failure", err)
	}
	_, err = f.stage()
	if !errors.Is(err, ErrCPUInputUnresolved) || f.starts[0] != 1 || f.puts[0] != 0 {
		t.Fatal("old incomplete handle was retried", err)
	}
}

func TestCPUInputStageProposedReadinessRejectsMissingOrDifferentEvidence(t *testing.T) {
	for _, mode := range []string{"omitted-private", "public", "version-two", "wrong-owner", "missing-versions", "missing-version-status", "uppercase-history-status", "lowercase-history-status", "numeric-history-status", "numeric-status", "history-case-status", "opaque-status", "missing-status", "extra-file", "missing-file", "duplicate-file", "unknown-size", "size-mismatch", "cursor-cycle"} {
		t.Run(mode, func(t *testing.T) {
			f := cpuStageNew(t)
			if _, err := f.stage(); err != nil {
				t.Fatal(err)
			}
			f.mode = mode
			before := f.creates
			result, err := f.stage()
			if !errors.Is(err, ErrCPUInputUnresolved) || result.Ready || f.creates != before {
				t.Fatal("incomplete/different proposed readiness evidence accepted", mode, err)
			}
			if (mode == "omitted-private" || mode == "public" || mode == "version-two" || mode == "wrong-owner") && result.Input != nil {
				t.Fatal("private exact-v1 input identity invented")
			}
			cpuStageAssertSingleEffects(t, f)
		})
	}
}

func TestCPUInputStageCreateAcknowledgmentExactLegacyAndObservedRefs(t *testing.T) {
	for _, mode := range []string{"", "create-legacy-ref-only", "create-observed"} {
		t.Run("mode="+mode, func(t *testing.T) {
			f := cpuStageNew(t)
			f.mode = mode
			result, err := f.stage()
			state := f.state()
			if err != nil || !result.Ready || result.Input == nil || result.Input.Version != 1 || !result.Input.Private || !state.DatasetCreateStarted || !state.CreateAcknowledged || f.creates != 1 {
				t.Fatal("exact create identity was not acknowledged and separately inspected", mode, err)
			}
			starts, puts := append([]int(nil), f.starts...), append([]int(nil), f.puts...)
			saves := f.saves
			if _, err = f.stage(); err != nil || f.creates != 1 || f.saves != saves || !reflect.DeepEqual(starts, f.starts) || !reflect.DeepEqual(puts, f.puts) {
				t.Fatal("acknowledged replay repeated creation/uploads", err)
			}
			cpuStageAssertSingleEffects(t, f)
			cpuStageAssertClosed(t, f)
		})
	}
	for _, mode := range []string{"create-observed-missing-url", "create-observed-empty-url", "create-observed-foreign-url", "create-legacy-foreign-url", "create-observed-foreign-ref", "create-observed-trailing-ref", "create-url-only", "create-url-as-ref", "create-empty-ref", "create-observed-error", "create-observed-tags"} {
		t.Run(mode, func(t *testing.T) {
			f := cpuStageNew(t)
			f.mode = mode
			result, err := f.stage()
			state := f.state()
			if !errors.Is(err, ErrCPUInputUnresolved) || result.Ready || result.Input != nil || !state.DatasetCreateStarted || state.CreateAcknowledged || f.creates != 1 || f.inspections != 0 {
				t.Fatal("different/incomplete create identity became an acknowledgment", mode, err)
			}
			starts, puts := append([]int(nil), f.starts...), append([]int(nil), f.puts...)
			saves := f.saves
			f.mode = "create-observed" // Only independent metadata may resolve readiness, never re-Create.
			result, err = f.stage()
			if err != nil || !result.Ready || result.Input == nil || f.creates != 1 || f.saves != saves || f.inspections != 4 || !reflect.DeepEqual(starts, f.starts) || !reflect.DeepEqual(puts, f.puts) || !reflect.DeepEqual(state, f.state()) {
				t.Fatal("unknown create recovery failed independent inspection or changed original effects/ACK", err)
			}
			cpuStageAssertSingleEffects(t, f)
			cpuStageAssertClosed(t, f)
		})
	}
}

func TestCPUInputStageObservedCreateOKIsNotReadiness(t *testing.T) {
	f := cpuStageNew(t)
	f.mode = "create-observed-not-ready"
	result, err := f.stage()
	state := f.state()
	if !errors.Is(err, ErrCPUInputUnresolved) || result.Ready || result.Input == nil || !state.CreateAcknowledged || f.creates != 1 || f.inspections != 2 {
		t.Fatal("create status Ok bypassed independent raw READY evidence", err)
	}
	cpuStageAssertSingleEffects(t, f)
	cpuStageAssertClosed(t, f)
}

func TestCPUInputStageObservedCreateACKRetainedBesideIndependentCloseError(t *testing.T) {
	f := cpuStageNew(t)
	f.mode = "create-observed"
	cfg := f.config()
	base := cfg.Client.Transport
	independent := errors.New("independent create response close failure")
	cfg.Client.Transport = cpuInputRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		response, err := base.RoundTrip(r)
		if err == nil && path.Base(r.URL.Path) == "CreateDataset" {
			response.Body = cpuStageCloseBody{ReadCloser: response.Body, err: independent}
		}
		return response, err
	})
	p, err := NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	result, err := p.Stage(context.Background(), f.plan)
	state := f.state()
	if !errors.Is(err, independent) || !errors.Is(err, ErrCPUInputUnresolved) || result.Ready || result.Input != nil || !state.CreateAcknowledged || f.creates != 1 || f.inspections != 0 {
		t.Fatal("observed exact acknowledgment was lost or independent error hidden", err)
	}
	starts, puts := append([]int(nil), f.starts...), append([]int(nil), f.puts...)
	saves := f.saves
	result, err = f.stage()
	if err != nil || !result.Ready || f.creates != 1 || f.saves != saves || !reflect.DeepEqual(starts, f.starts) || !reflect.DeepEqual(puts, f.puts) {
		t.Fatal("positive acknowledgment recovery repeated effects", err)
	}
	cpuStageAssertSingleEffects(t, f)
	cpuStageAssertClosed(t, f)
}

func TestCPUInputStageRejectedCallbacksAndStaticBindingsStopBeforeRPC(t *testing.T) {
	for _, kind := range []string{"dataset", "manifest", "origins", "save-nil", "open-nil", "callback-mutation", "callback-stale", "mutual-exclusive"} {
		t.Run(kind, func(t *testing.T) {
			f := cpuStageNew(t)
			cfg := f.config()
			switch kind {
			case "dataset":
				cfg.InputStaging.Dataset.Slug = "different"
			case "manifest":
				cfg.InputStaging.Manifest.Files[0].Path = "changed"
			case "origins":
				cfg.InputStaging.UploadOrigins = nil
			case "save-nil":
				cfg.InputStaging.SaveCheckpoint = nil
			case "open-nil":
				cfg.InputStaging.OpenArtifact = nil
			case "callback-mutation":
				cfg.InputStaging.SaveCheckpoint = func(_ context.Context, next CPUInputCheckpoint) (CPUInputCheckpoint, error) {
					next.Uploads[1].Started = true
					return next, nil
				}
			case "callback-stale":
				cfg.InputStaging.SaveCheckpoint = func(context.Context, CPUInputCheckpoint) (CPUInputCheckpoint, error) { return f.state(), nil }
			case "mutual-exclusive":
				_, input, _ := cpuFixture(t)
				cfg.QualifiedInput = &input
			}
			p, err := NewCPUHTTP(cfg)
			if err == nil {
				_, err = p.Stage(context.Background(), f.plan)
			}
			if err == nil || f.starts[0] != 0 || f.creates != 0 {
				t.Fatal("invalid local staging configuration/progress reached RPC")
			}
		})
	}
}

func cpuStageExpired(t *testing.T, f *cpuStageFixture) {
	t.Helper()
	b := f.plan.Bundle.Bundle
	b.KaggleCPU.IssuedAt = time.Now().Add(-2 * time.Minute)
	b.Members[0].Work.Assignment.StopNewUnitsAt = time.Now().Add(-time.Minute)
	b.Members[0].AssignmentDigest, _ = contracts.Digest(*b.Members[0].Work.Assignment)
	f.plan.Bundle.Bundle = b
	f.plan.Bundle.BundleDigest, _ = contracts.Digest(b)
	var err error
	f.manifest, err = BuildCPUInputManifest(f.plan, f.agent)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(f.manifest)
	f.journal.Manifest = contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/json"}
}
func TestCPUInputStageOriginalDeadlineAndCancellationGuardNewEffects(t *testing.T) {
	f := cpuStageNew(t)
	cpuStageExpired(t, f)
	if result, err := f.stage(); !errors.Is(err, ErrCPUInputUnresolved) || result.Ready || f.saves != 0 || f.starts[0] != 0 {
		t.Fatal("expired original window started effects", err)
	}
	f = cpuStageNew(t)
	cfg := f.config()
	p, err := NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = p.Stage(ctx, f.plan); err != context.Canceled || f.saves != 0 || f.starts[0] != 0 {
		t.Fatal("canceled entry started work", err)
	}
	for _, cancelAt := range []int{1, 2, 10} {
		t.Run(fmt.Sprintf("cancel-after-save%d", cancelAt), func(t *testing.T) {
			f := cpuStageNew(t)
			cfg := f.config()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cfg.InputStaging.SaveCheckpoint = func(metadata context.Context, next CPUInputCheckpoint) (CPUInputCheckpoint, error) {
				state, err := f.save(metadata, next)
				if f.saves == cancelAt {
					cancel()
				}
				return state, err
			}
			p, err := NewCPUHTTP(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = p.Stage(ctx, f.plan); !errors.Is(err, context.Canceled) {
				t.Fatal("callback cancellation was hidden", err)
			}
			if cancelAt == 1 && f.starts[0] != 0 || cancelAt == 2 && (f.starts[0] != 1 || f.puts[0] != 0) || cancelAt == 10 && f.creates != 0 {
				t.Fatal("new effect started after original caller cancellation")
			}
			cpuStageAssertClosed(t, f)
		})
	}
}

func TestCPUInputStageAcknowledgedReadOnlyInspectionCanOutliveOriginalWindow(t *testing.T) {
	f := cpuStageNew(t)
	cpuStageExpired(t, f)
	state := checkpointCompleteUploads(t, f.state(), f.manifest)
	state.DatasetCreateStarted = true
	state.CreateAcknowledged = true
	f.journal = state
	result, err := f.stage()
	if err != nil || !result.Ready || f.saves != 0 || f.creates != 0 || len(f.opened) != 0 {
		t.Fatal("expired window blocked read-only evidence or renewed effects", err)
	}
	for i := range f.starts {
		if f.starts[i] != 0 || f.puts[i] != 0 {
			t.Fatal("read-only inspection repeated an upload")
		}
	}
}

func TestCPUInputStageCallbackLocalFailureAndOwnedOpenAreNotLost(t *testing.T) {
	f := cpuStageNew(t)
	cfg := f.config()
	sentinel := errors.New("independent local persistence failure")
	cfg.InputStaging.SaveCheckpoint = func(context.Context, CPUInputCheckpoint) (CPUInputCheckpoint, error) {
		return CPUInputCheckpoint{}, errors.Join(context.Canceled, sentinel)
	}
	p, err := NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.Stage(context.Background(), f.plan)
	var remote *CPUHTTPError
	if !errors.Is(err, context.Canceled) || !errors.Is(err, sentinel) || errors.As(err, &remote) || f.starts[0] != 0 {
		t.Fatal("local error became remote/ordinary unresolved", err)
	}
	f = cpuStageNew(t)
	cfg = f.config()
	open := cfg.InputStaging.OpenArtifact
	cfg.InputStaging.OpenArtifact = func(ctx context.Context, a contracts.Artifact) (*os.File, error) {
		file, err := open(ctx, a)
		return file, errors.Join(err, sentinel)
	}
	p, err = NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.Stage(context.Background(), f.plan)
	if !errors.Is(err, sentinel) || f.puts[0] != 0 {
		t.Fatal("catalog failure allowed PUT or lost cause", err)
	}
	cpuStageAssertClosed(t, f)
}

func TestCPUInputStageReadOnlyThrottlePreservesRetryAfterAndNoEffects(t *testing.T) {
	f := cpuStageNew(t)
	if _, err := f.stage(); err != nil {
		t.Fatal(err)
	}
	before := f.state()
	f.mode = "metadata-429"
	result, err := f.stage()
	var remote *CPUHTTPError
	if result.Ready || !errors.Is(err, ErrCPUInputUnresolved) || !errors.As(err, &remote) || remote.Status != 429 || result.RetryAfter != 7*time.Second {
		t.Fatal("read-only throttle lost provenance or became ready", err)
	}
	if !reflect.DeepEqual(before, f.state()) {
		t.Fatal("read-only HTTP failure changed checkpoint")
	}
	cpuStageAssertSingleEffects(t, f)
}

func TestCPUInputStageCancellationAfterCatalogOpenClosesWithoutPUT(t *testing.T) {
	f := cpuStageNew(t)
	cfg := f.config()
	open := cfg.InputStaging.OpenArtifact
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg.InputStaging.OpenArtifact = func(ctx context.Context, a contracts.Artifact) (*os.File, error) {
		file, err := open(ctx, a)
		cancel()
		return file, err
	}
	p, err := NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.Stage(ctx, f.plan)
	if !errors.Is(err, context.Canceled) || len(f.opened) != 1 || f.puts[0] != 0 {
		t.Fatal("PUT started after caller cancellation", err)
	}
	cpuStageAssertClosed(t, f)
}
