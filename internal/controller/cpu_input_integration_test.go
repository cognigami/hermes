package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"hermes/internal/platform"
)

// These servers exercise proposed wire semantics only. No application executes,
// and no provider-account/privacy/mount-version qualification is implied.
type ciFixture struct {
	*cmFixture
	manifest              kaggle.CPUInputManifest
	dataset               kaggle.CPUInputDatasetSpec
	starts, puts, creates atomic.Int64
	inspections           atomic.Int64
	failure               atomic.Int64 // 1: Start429; 2: second PUT503; 3: Create500
	ready                 atomic.Bool
	inventoryMismatch     atomic.Bool
	foreignCallback       atomic.Bool
	t                     *testing.T
}

func ciNew(t *testing.T) *ciFixture {
	t.Helper()
	f := &ciFixture{cmFixture: cmNew(t), t: t}
	f.input.Ref.Version = 1
	f.dataset = kaggle.CPUInputDatasetSpec{Owner: f.input.Ref.Owner, Slug: f.input.Ref.Slug, Title: "Synthetic immutable input", LicenseName: "other"}
	var err error
	f.manifest, err = kaggle.BuildCPUInputManifest(f.plan, f.f.runtime.Executable)
	if err != nil {
		t.Fatal(err)
	}
	f.ready.Store(true)
	f.correlate.Store(1)
	server := httptest.NewTLSServer(http.HandlerFunc(f.serveInput))
	f.server = server
	t.Cleanup(server.Close)
	var policy contracts.ResourcePolicy
	if err = json.Unmarshal(encoded(f.f.cfg.ResourcePolicy), &policy); err != nil {
		t.Fatal(err)
	}
	policy.Revision++
	policy.TransferSlots = 1
	ingressPolicyChange(t, f.f.c, policy)
	f.f.cfg.ResourcePolicy = &policy
	return f
}
func (f *ciFixture) setup(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
	cfg, err := f.cmFixture.setup(ctx, owner, plan, pinned)
	if err != nil {
		return cfg, err
	}
	cfg.QualifiedInput = nil
	cfg.Source = kaggle.PreparedSource{}
	cfg.InputStaging = &kaggle.CPUInputStagingConfig{
		Agent: f.f.runtime.Executable, Dataset: f.dataset, UploadOrigins: []string{f.server.URL},
		// Untrusted dynamic copies/callbacks from setup must be overwritten.
		Manifest: kaggle.CPUInputManifest{SchemaVersion: 999}, Checkpoint: kaggle.CPUInputCheckpoint{SchemaVersion: 999},
		SaveCheckpoint: func(context.Context, kaggle.CPUInputCheckpoint) (kaggle.CPUInputCheckpoint, error) {
			f.foreignCallback.Store(true)
			return kaggle.CPUInputCheckpoint{}, errors.New("foreign save callback")
		},
		OpenArtifact: func(context.Context, contracts.Artifact) (*os.File, error) {
			f.foreignCallback.Store(true)
			return nil, errors.New("foreign open callback")
		},
	}
	if owner.Phase != ManagedStaging {
		if pinned != nil {
			// Deliberately wrong: recovery must restore opaque original source.
			cfg.Source = kaggle.PreparedSource{Text: "configuration changed; do not repin"}
			return cfg, nil
		}
		if owner.Input == nil {
			return cfg, errors.New("source requested before positive staged input")
		}
		input := f.input
		input.Ref = *owner.Input
		cfg.Source, err = kaggle.GenerateNotebook(plan, kaggle.TrustedBootstrapSpec{Input: input, SubmissionKey: owner.SubmissionKey, InputRoot: "/input", AgentPath: "/input/hermes-agent", AgentArtifact: f.f.runtime.Executable, AgentVersion: "fixture", Runtimes: []agent.FiniteRuntimeBinding{{Reference: f.f.runtime, Argv: []string{"/input/runtime"}}}, PrivateRoot: "/private", SavedWorkingRoot: "/working", PublicationRoot: "/working/compact", MetadataDirectory: "/metadata", DeploymentBudgetBytes: 1 << 20, MaxArtifactBytes: 1 << 20})
	}
	return cfg, err
}
func (f *ciFixture) stageState() (ManagedSession, kaggle.CPUInputCheckpoint, bool) {
	owner, err := f.f.c.ManagedSession(context.Background(), f.owner.ID)
	if err != nil {
		f.t.Error(err)
		return owner, kaggle.CPUInputCheckpoint{}, false
	}
	state, err := f.f.c.loadManagedCPUInput(context.Background(), owner)
	if err != nil {
		f.t.Error("protected catalog/checkpoint not committed before effect", err)
		return owner, state, false
	}
	if owner.Phase != ManagedStaging || owner.ActiveInstance == "" || owner.PreparedSource != nil || owner.SubmissionKey != f.owner.SubmissionKey || owner.BundleDigest != f.owner.BundleDigest {
		f.t.Error("staging changed owner/rights or pinned source too early")
	}
	return owner, state, true
}
func (f *ciFixture) serveInput(w http.ResponseWriter, r *http.Request) {
	reply := func(value any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(value)
	}
	if strings.HasPrefix(r.URL.Path, "/upload/") {
		f.puts.Add(1)
		_, state, ok := f.stageState()
		index, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/upload/"))
		if !ok || err != nil || index < 0 || index >= len(state.Uploads) {
			http.Error(w, "invalid fixture upload", 500)
			return
		}
		if r.Method != http.MethodPut || r.Header.Get("Authorization") != "" || !state.Uploads[index].Started || state.Uploads[index].Token == "" || state.Uploads[index].CreateURL == "" || state.Uploads[index].Complete {
			f.t.Error("unsigned PUT lacked durable original handle")
		}
		body, err := io.ReadAll(r.Body)
		file := f.manifest.Files[index]
		if err != nil || int64(len(body)) != file.Artifact.Size || contracts.Hash(body) != file.Artifact.Digest {
			f.t.Error("PUT did not read original verified catalog artifact")
		}
		if f.failure.Load() == 2 && index == 1 {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(201)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/v1/kernels.") {
		if strings.HasSuffix(r.URL.Path, "/SaveKernel") {
			owner, err := f.f.c.ManagedSession(context.Background(), f.owner.ID)
			if err != nil || owner.Phase != ManagedSubmitting || owner.PreparedSource == nil || owner.Input == nil {
				f.t.Error("Save preceded committed source pin/submit intent")
			}
		}
		f.cmFixture.serve(w, r)
		return
	}
	if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer fake-managed-test" {
		http.Error(w, "method/auth", 403)
		return
	}
	_, state, ok := f.stageState()
	if !ok {
		http.Error(w, "missing durable input state", 500)
		return
	}
	switch r.URL.Path {
	case "/v1/blobs.BlobApiService/StartBlobUpload":
		index := int(f.starts.Add(1)) - 1
		if index >= len(state.Uploads) || !state.Uploads[index].Started || state.Uploads[index].Token != "" {
			f.t.Error("Start lacked original durable intent")
			http.Error(w, "bad start", 500)
			return
		}
		if f.failure.Load() == 1 {
			w.Header().Set("Retry-After", "2")
			w.WriteHeader(429)
			reply(map[string]any{})
			return
		}
		reply(map[string]any{"token": fmt.Sprintf("synthetic-token-%d", index), "createUrl": fmt.Sprintf("%s/upload/%d", f.server.URL, index)})
	case "/v1/datasets.DatasetApiService/CreateDataset":
		f.creates.Add(1)
		if !state.DatasetCreateStarted || state.CreateAcknowledged {
			f.t.Error("Create lacked durable unacknowledged intent")
		}
		for _, upload := range state.Uploads {
			if !upload.Complete {
				f.t.Error("Create ran before every upload completed")
			}
		}
		if f.failure.Load() == 3 {
			w.WriteHeader(500)
			reply(map[string]any{})
			return
		}
		reply(map[string]any{"ref": f.dataset.Owner + "/" + f.dataset.Slug})
	case "/v1/datasets.DatasetApiService/GetDataset":
		f.inspections.Add(1)
		if !state.DatasetCreateStarted {
			f.t.Error("readiness before durable original create intent")
		}
		for _, upload := range state.Uploads {
			if !upload.Complete {
				f.t.Error("readiness probed an incomplete upload")
			}
		}
		var request map[string]any
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request["ownerSlug"] != f.dataset.Owner || request["datasetSlug"] != f.dataset.Slug {
			f.t.Error("readiness changed original dataset identity", err)
		}
		status := "Ready"
		if !f.ready.Load() {
			status = "NOT_YET_PERSISTED"
		}
		reply(map[string]any{"id": 9, "ref": f.dataset.Owner + "/" + f.dataset.Slug, "isPrivate": true, "currentVersionNumber": 1, "versions": []map[string]any{{"versionNumber": 1, "status": status}}})
	case "/v1/datasets.DatasetApiService/GetDatasetStatus":
		f.inspections.Add(1)
		reply(map[string]any{"status": "READY"})
	case "/v1/datasets.DatasetApiService/ListDatasetFiles":
		f.inspections.Add(1)
		var request map[string]any
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request["datasetVersionNumber"] != float64(1) || request["ownerSlug"] != f.dataset.Owner || request["datasetSlug"] != f.dataset.Slug {
			f.t.Error("file listing not explicit original v1")
		}
		files := []map[string]any{}
		for _, file := range f.manifest.Files {
			size := file.Artifact.Size
			if f.inventoryMismatch.Load() {
				size++
			}
			files = append(files, map[string]any{"name": file.Path, "totalBytes": size})
		}
		reply(map[string]any{"datasetFiles": files})
	default:
		f.t.Error("unexpected input route")
		http.Error(w, "unexpected route", 500)
	}
}
func (f *ciFixture) advance(t *testing.T, setup ManagedCPUSetup) (ManagedSession, error) {
	t.Helper()
	msDue(t, f.f.c, f.owner.ID)
	return f.f.c.AdvanceKaggleCPUSession(context.Background(), setup, nil)
}
func ciReadCheckpoint(t *testing.T, c *Controller, id string) kaggle.CPUInputCheckpoint {
	t.Helper()
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	state, exists, err := managedCPUInputRead(tx, id)
	if err != nil || !exists {
		t.Fatal("private original checkpoint absent", err)
	}
	return state
}

func TestAutomaticCPUInputStageBeforeSourcePinAndSingleSubmission(t *testing.T) {
	f := ciNew(t)
	before, err := f.f.c.FiniteBundle(context.Background(), f.owner.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := f.advance(t, f.setup)
	if err != nil || owner.Phase != ManagedStaged || owner.Input == nil || owner.Input.Version != 1 || owner.PreparedSource != nil || f.saves.Load() != 0 {
		t.Fatal("stage required/pinned source or failed to retain positive input", err)
	}
	if f.starts.Load() != int64(len(f.manifest.Files)) || f.puts.Load() != int64(len(f.manifest.Files)) || f.creates.Load() != 1 || f.foreignCallback.Load() {
		t.Fatal("effects or dynamic setup callbacks were not owned")
	}
	state := ciReadCheckpoint(t, f.f.c, owner.ID)
	if !state.CreateAcknowledged {
		t.Fatal("readiness skipped private acknowledgment")
	}
	owner, err = f.advance(t, f.setup)
	if err != nil || owner.Phase != ManagedRunning || owner.PreparedSource == nil || owner.Execution == nil || f.saves.Load() != 1 {
		t.Fatal("ready source was not pinned before one submission", err)
	}
	originalSource := *owner.PreparedSource
	for _, drift := range []string{"agent", "dataset"} {
		setup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
			cfg, err := f.setup(ctx, owner, plan, pinned)
			if drift == "agent" {
				cfg.InputStaging.Agent.Size++
			} else {
				cfg.InputStaging.Dataset.Title = "changed after pin"
			}
			return cfg, err
		}
		rejected, driftErr := f.advance(t, setup)
		if driftErr == nil || rejected.PreparedSource == nil || *rejected.PreparedSource != originalSource || f.saves.Load() != 1 {
			t.Fatal("pinned recovery accepted static staging drift", driftErr)
		}
	}
	after, err := f.f.c.FiniteBundle(context.Background(), f.owner.BundleID)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("staging renewed or altered original bundle/rights", err)
	}
	if err = f.f.c.Close(); err != nil {
		t.Fatal(err)
	}
	f.f.c, err = Open(f.f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer f.f.c.Close()
	owner, err = f.advance(t, f.setup)
	if err != nil || owner.PreparedSource == nil || *owner.PreparedSource != originalSource || f.saves.Load() != 1 || f.creates.Load() != 1 {
		t.Fatal("recovery regenerated source or repeated dispatch", err)
	}
}

func TestAutomaticCPUInputAcknowledgedNotReadyRestartDefersSourceAndOnlyInspects(t *testing.T) {
	f := ciNew(t)
	f.ready.Store(false)
	owner, err := f.advance(t, f.setup)
	if !errors.Is(err, kaggle.ErrCPUInputUnresolved) || owner.Phase != ManagedStaging || owner.PreparedSource != nil || owner.Input == nil {
		t.Fatal("partial metadata observation authorized source preparation", err)
	}
	starts, puts, creates := f.starts.Load(), f.puts.Load(), f.creates.Load()
	if err = f.f.c.Close(); err != nil {
		t.Fatal(err)
	}
	f.f.c, err = Open(f.f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer f.f.c.Close()
	f.ready.Store(true)
	owner, err = f.advance(t, f.setup)
	if err != nil || owner.Phase != ManagedStaged || owner.PreparedSource != nil || f.saves.Load() != 0 || f.starts.Load() != starts || f.puts.Load() != puts || f.creates.Load() != creates {
		t.Fatal("acknowledged recovery repeated effects or pinned before stage finish", err)
	}
	owner, err = f.advance(t, f.setup)
	if err != nil || owner.Phase != ManagedRunning || owner.PreparedSource == nil || f.saves.Load() != 1 {
		t.Fatal("next owned step did not prepare and pin ready source", err)
	}
}

func TestAutomaticCPUInputRejectsPrematureSourceAndMixedModeBeforeEffects(t *testing.T) {
	for _, mode := range []string{"source", "qualified"} {
		t.Run(mode, func(t *testing.T) {
			f := ciNew(t)
			setup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				cfg, err := f.setup(ctx, owner, plan, pinned)
				if mode == "source" {
					cfg.Source = f.source
				} else {
					cfg.QualifiedInput = &f.input
				}
				return cfg, err
			}
			owner, err := f.advance(t, setup)
			if err == nil || owner.Phase != ManagedStaging || owner.PreparedSource != nil || f.starts.Load() != 0 || f.creates.Load() != 0 || f.saves.Load() != 0 {
				t.Fatal("premature source/mixed mode caused an effect", err)
			}
		})
	}
}

func TestAutomaticCPUInputRestartNeverRepushesOrInspectsUnknownUploads(t *testing.T) {
	for _, failure := range []int64{1, 2} {
		t.Run(fmt.Sprint(failure), func(t *testing.T) {
			f := ciNew(t)
			f.failure.Store(failure)
			owner, err := f.advance(t, f.setup)
			var expected *managedOperationError
			if !errors.Is(err, kaggle.ErrCPUInputUnresolved) || !errors.As(err, &expected) || owner.Phase != ManagedStaging || owner.PreparedSource != nil {
				t.Fatal("ordinary unresolved intent was lost or classified fatal", err)
			}
			state := ciReadCheckpoint(t, f.f.c, owner.ID)
			if failure == 1 && (!state.Uploads[0].Started || state.Uploads[0].Token != "") {
				t.Fatal("unknown Start state not preserved")
			}
			if failure == 2 && (!state.Uploads[0].Complete || !state.Uploads[1].Started || state.Uploads[1].Token == "" || state.Uploads[1].Complete) {
				t.Fatal("good prefix and incomplete known handle not preserved")
			}
			starts, puts, creates := f.starts.Load(), f.puts.Load(), f.creates.Load()
			if err = f.f.c.Close(); err != nil {
				t.Fatal(err)
			}
			f.f.c, err = Open(f.f.cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer f.f.c.Close()
			f.failure.Store(0)
			owner, err = f.advance(t, f.setup)
			if !errors.Is(err, kaggle.ErrCPUInputUnresolved) || owner.Phase != ManagedStaging || owner.PreparedSource != nil || f.starts.Load() != starts || f.puts.Load() != puts || f.creates.Load() != creates || f.saves.Load() != 0 || f.inspections.Load() != 0 || !reflect.DeepEqual(state, ciReadCheckpoint(t, f.f.c, owner.ID)) {
				t.Fatal("recovery repeated/probed an ambiguous upload, changed checkpoint or prepared source", err)
			}
		})
	}
}

func TestAutomaticCPUInputPostStageStaticAndModeDriftRejected(t *testing.T) {
	for _, change := range []string{"agent", "dataset", "mode", "qualified", "source-binding"} {
		t.Run(change, func(t *testing.T) {
			f := ciNew(t)
			if _, err := f.advance(t, f.setup); err != nil {
				t.Fatal(err)
			}
			setup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				cfg, err := f.setup(ctx, owner, plan, pinned)
				switch change {
				case "agent":
					cfg.InputStaging.Agent.Size++
				case "dataset":
					cfg.InputStaging.Dataset.Title = "changed intent"
				case "mode":
					cfg.InputStaging = nil
					cfg.QualifiedInput = &f.input
				case "qualified":
					cfg.QualifiedInput = &f.input
				case "source-binding":
					input := f.input
					input.Ref.Slug = "different-input"
					cfg.Source, err = kaggle.GenerateNotebook(plan, kaggle.TrustedBootstrapSpec{Input: input, SubmissionKey: owner.SubmissionKey, InputRoot: "/input", AgentPath: "/input/hermes-agent", AgentArtifact: f.f.runtime.Executable, AgentVersion: "fixture", Runtimes: []agent.FiniteRuntimeBinding{{Reference: f.f.runtime, Argv: []string{"/input/runtime"}}}, PrivateRoot: "/private", SavedWorkingRoot: "/working", PublicationRoot: "/working/compact", MetadataDirectory: "/metadata", DeploymentBudgetBytes: 1 << 20, MaxArtifactBytes: 1 << 20})
				}
				return cfg, err
			}
			owner, err := f.advance(t, setup)
			if err == nil || owner.Phase != ManagedStaged || owner.PreparedSource != nil || f.saves.Load() != 0 || f.creates.Load() != 1 {
				t.Fatal("changed source/static intent or mode was accepted", err)
			}
		})
	}
}

type ciRoundTrip func(*http.Request) (*http.Response, error)

func (f ciRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type ciCloseFailure struct {
	io.ReadCloser
	failure error
}

func (b ciCloseFailure) Close() error { return errors.Join(b.ReadCloser.Close(), b.failure) }

func TestAutomaticCPUInputCommittedPendingDoesNotMaskLocalFatalSiblings(t *testing.T) {
	for _, mode := range []string{"checkpoint", "checkpoint-EOF", "checkpoint-canceled", "checkpoint-deadline", "HTTP-plus-close"} {
		t.Run(mode, func(t *testing.T) {
			f := ciNew(t)
			var fatal error = errors.New("local owned failure")
			switch mode {
			case "checkpoint-EOF":
				fatal = io.EOF
			case "checkpoint-canceled":
				fatal = context.Canceled
			case "checkpoint-deadline":
				fatal = context.DeadlineExceeded
			}
			setup := f.setup
			if strings.HasPrefix(mode, "checkpoint") {
				f.f.c.testCommitBoundary = func(operation string, committed bool) error {
					if operation == "cpu-input-checkpoint" && !committed && f.starts.Load() > 0 {
						return fatal
					}
					return nil
				}
				defer func() { f.f.c.testCommitBoundary = nil }()
			} else {
				f.failure.Store(1)
				setup = func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
					cfg, err := f.setup(ctx, owner, plan, pinned)
					client := *cfg.Client
					base := client.Transport
					client.Transport = ciRoundTrip(func(r *http.Request) (*http.Response, error) {
						response, err := base.RoundTrip(r)
						if response != nil {
							response.Body = ciCloseFailure{response.Body, fatal}
						}
						return response, err
					})
					cfg.Client = &client
					return cfg, err
				}
			}
			owner, err := f.advance(t, setup)
			var ordinary *managedOperationError
			if !errors.Is(err, fatal) || errors.As(err, &ordinary) || owner.Phase != ManagedStaging || owner.PreparedSource != nil || f.starts.Load() != 1 || f.puts.Load() != 0 {
				t.Fatal("local fatal failure masked by pending/HTTP ownership", err)
			}
			stored, loadErr := f.f.c.ManagedSession(context.Background(), owner.ID)
			if loadErr != nil || stored.ActiveInstance != "" || stored.LastError != err.Error() {
				t.Fatal("local failure did not finish its owner metadata commit")
			}
			// Feed the real committed callback error through the shared standing
			// service loop and its actual command-layer cancellation predicate.
			// No command coordinator/executable or duplicate join loop is run.
			lifetime, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			serviceErr := f.f.c.runCPUServiceSteps(lifetime, time.Hour, func(context.Context) (ManagedSession, error) {
				return owner, err
			})
			if lifetime.Err() != nil || serviceErr != err || platform.IsPureCancellation(serviceErr) {
				t.Fatal("local callback failure was swallowed by service/cancellation disposition")
			}
			if mode == "HTTP-plus-close" {
				var remote *kaggle.CPUHTTPError
				if !errors.As(err, &remote) || remote.Status != 429 {
					t.Fatal("fatal sibling hid remote provenance")
				}
			}
		})
	}
}
