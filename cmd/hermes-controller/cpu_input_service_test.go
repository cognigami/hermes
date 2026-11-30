package main

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
	"hermes/internal/platform"
)

const cmaCapabilityMarker = "SYNTHETIC-PRIVATE-UPLOAD-CAPABILITY"

// Proposed direct-file semantics supplied by a local TLS fake only. These
// inert catalog bytes are never executed and do not qualify a provider mount.
type cmaFixture struct {
	*cmsFixture
	manifest                                            kaggle.CPUInputManifest
	dataset                                             kaggle.CPUInputDatasetSpec
	payloads                                            map[string][]byte
	ready                                               atomic.Bool
	pinController                                       atomic.Pointer[controller.Controller]
	starts, puts, creates, metadata, lists, saves, gets atomic.Int64
	mu                                                  sync.Mutex
	source                                              string
	t                                                   *testing.T
}

func cmaNew(t *testing.T) *cmaFixture {
	t.Helper()
	f := &cmaFixture{cmsFixture: cmsNew(t), t: t}
	agentData := []byte("separately supplied inert agent metadata; never executed")
	runtimeData := []byte("inert supplied Linux runtime metadata, never executed")
	agent := f.cfg.Bootstrap.AgentArtifact
	if err := f.c.PublishArtifact(context.Background(), agent.Digest, agent.Size, "", bytes.NewReader(agentData)); err != nil {
		t.Fatal(err)
	}
	var err error
	f.manifest, err = kaggle.BuildCPUInputManifest(f.plan, agent)
	if err != nil {
		t.Fatal(err)
	}
	f.payloads = map[string][]byte{contracts.Hash(agentData): agentData, contracts.Hash(runtimeData): runtimeData}
	for _, file := range f.manifest.Files {
		body, ok := f.payloads[file.Artifact.Digest]
		if !ok || int64(len(body)) != file.Artifact.Size {
			t.Fatal("fixture has no original catalog body")
		}
	}
	server := httptest.NewTLSServer(http.HandlerFunc(f.serve))
	t.Cleanup(server.Close)
	f.provider = server
	f.cfg.HTTP.Origin = server.URL
	if err = os.WriteFile(f.cfg.HTTP.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0644); err != nil {
		t.Fatal(err)
	}
	f.cfg.Input = nil
	f.dataset = kaggle.CPUInputDatasetSpec{Owner: "dataset-owner", Slug: "automatic-private-input", Title: "Synthetic automatic input", LicenseName: "other"}
	f.cfg.InputStaging = &cpuServiceInputStaging{Dataset: f.dataset, UploadOrigins: []string{server.URL}}
	f.cfg.Bootstrap.AgentPath = "/input/hermes-agent"
	for i := range f.cfg.Bootstrap.Runtimes {
		binding := &f.cfg.Bootstrap.Runtimes[i]
		binding.Argv = []string{"/input/blobs/" + binding.Reference.Executable.Digest}
	}
	cmsWrite(t, f.configFile, f.cfg)
	return f
}
func (f *cmaFixture) serve(w http.ResponseWriter, r *http.Request) {
	reply := func(value any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(value)
	}
	if strings.HasPrefix(r.URL.Path, "/upload/") {
		f.puts.Add(1)
		index, err := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/upload/"))
		if err != nil || index < 0 || index >= len(f.manifest.Files) {
			f.t.Error("unknown synthetic upload")
			http.Error(w, "unknown upload", 500)
			return
		}
		if r.Method != http.MethodPut || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			f.t.Error("PUT was not unsigned/cookie-free")
		}
		file := f.manifest.Files[index]
		body, err := io.ReadAll(io.LimitReader(r.Body, file.Artifact.Size+1))
		if err != nil || r.ContentLength != file.Artifact.Size || !bytes.Equal(body, f.payloads[file.Artifact.Digest]) {
			f.t.Error("PUT did not contain exact original catalog bytes")
		}
		w.WriteHeader(http.StatusCreated)
		return
	}
	if r.Method != http.MethodPost || r.Header.Get("Authorization") != cmsFakeAuthorization {
		f.t.Error("API method/explicit synthetic authorization changed")
		http.Error(w, "method/auth", 403)
		return
	}
	http.SetCookie(w, &http.Cookie{Name: "synthetic-api-only", Value: "do-not-forward", Path: "/"})
	dataset := f.dataset
	ref := dataset.Owner + "/" + dataset.Slug
	switch r.URL.Path {
	case "/v1/blobs.BlobApiService/StartBlobUpload":
		index := int(f.starts.Add(1)) - 1
		if index >= len(f.manifest.Files) {
			f.t.Error("Start was repeated")
			http.Error(w, "repeated start", 500)
			return
		}
		reply(map[string]any{"token": fmt.Sprintf("%s-token-%d", cmaCapabilityMarker, index), "createUrl": fmt.Sprintf("%s/upload/%d?cap=%s", f.provider.URL, index, cmaCapabilityMarker)})
	case "/v1/datasets.DatasetApiService/CreateDataset":
		f.creates.Add(1)
		var request struct {
			OwnerSlug   string `json:"ownerSlug"`
			Slug        string `json:"slug"`
			Title       string `json:"title"`
			LicenseName string `json:"licenseName"`
			IsPrivate   bool   `json:"isPrivate"`
			Files       []struct {
				Token string `json:"token"`
			} `json:"files"`
			Directories []struct {
				Name  string `json:"name"`
				Files []struct {
					Token string `json:"token"`
				} `json:"files"`
			} `json:"directories"`
		}
		if err := contracts.Decode(r.Body, &request); err != nil || !request.IsPrivate || request.OwnerSlug != dataset.Owner || request.Slug != dataset.Slug || request.Title != dataset.Title || request.LicenseName != dataset.LicenseName || len(request.Files) != 1 || len(request.Directories) != 1 || request.Directories[0].Name != "blobs" || len(request.Directories[0].Files) != len(f.manifest.Files)-1 || f.puts.Load() != int64(len(f.manifest.Files)) {
			f.t.Error("Create was not explicit private original direct-file input")
		}
		reply(map[string]any{"ref": ref})
	case "/v1/datasets.DatasetApiService/GetDataset":
		f.metadata.Add(1)
		status := "NOT_YET_PERSISTED"
		if f.ready.Load() {
			status = "READY"
		}
		reply(map[string]any{"id": 91, "ref": ref, "isPrivate": true, "currentVersionNumber": 1, "versions": []map[string]any{{"versionNumber": 1, "status": status}}})
	case "/v1/datasets.DatasetApiService/GetDatasetStatus":
		reply(map[string]any{"status": "READY"})
	case "/v1/datasets.DatasetApiService/ListDatasetFiles":
		f.lists.Add(1)
		var request map[string]any
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request["datasetVersionNumber"] != float64(1) || request["ownerSlug"] != dataset.Owner || request["datasetSlug"] != dataset.Slug {
			f.t.Error("file listing did not name exact original v1")
		}
		files := []map[string]any{}
		for _, file := range f.manifest.Files {
			files = append(files, map[string]any{"name": file.Path, "totalBytes": file.Artifact.Size})
		}
		reply(map[string]any{"datasetFiles": files})
	case "/v1/kernels.KernelsApiService/SaveKernel":
		f.saves.Add(1)
		if !f.ready.Load() || f.lists.Load() == 0 {
			f.t.Error("Save preceded input readiness/file checks")
		}
		var request struct {
			Text string `json:"text"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			f.t.Error("invalid synthetic Save request")
		}
		if c := f.pinController.Load(); c != nil {
			owner, err := c.ManagedSession(context.Background(), f.owner.ID)
			if err != nil || owner.Phase != controller.ManagedSubmitting || owner.PreparedSource == nil || owner.PreparedSource.Digest != contracts.Hash([]byte(request.Text)) {
				f.t.Error("service Save preceded committed original source pin/submit intent")
			}
		}
		f.mu.Lock()
		f.source = request.Text
		f.mu.Unlock()
		reply(map[string]any{"ref": "notebook-owner/supplied-kernel", "versionNumber": 7, "kernelId": 99})
	case "/v1/kernels.KernelsApiService/GetKernel":
		f.gets.Add(1)
		http.Error(w, "synthetic exact correlation unavailable", http.StatusServiceUnavailable)
	default:
		f.t.Error("unexpected synthetic service route")
		http.Error(w, "unexpected", 500)
	}
}
func cmaStartService(t *testing.T, c *controller.Controller, service *cpuManagedService) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.RunKaggleCPUSessions(ctx, service.ownerID, service.setup, service.interval) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if !platform.IsPureCancellation(err) {
					t.Error("local automatic service did not cancel cleanly", err)
				}
			case <-time.After(5 * time.Second):
				t.Error("local automatic service did not join")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}
func cmaPending(t *testing.T, f *cmaFixture, c *controller.Controller) controller.ManagedSession {
	t.Helper()
	var owner controller.ManagedSession
	cmsWait(t, func() bool {
		var err error
		owner, err = c.ManagedSession(context.Background(), f.owner.ID)
		return err == nil && owner.Phase == controller.ManagedStaging && owner.Input != nil && owner.ActiveInstance == ""
	})
	if owner.PreparedSource != nil || f.saves.Load() != 0 || f.starts.Load() != int64(len(f.manifest.Files)) || f.puts.Load() != int64(len(f.manifest.Files)) || f.creates.Load() != 1 {
		t.Fatal("pending READY prepared source or repeated an effect")
	}
	return owner
}
func cmaAssertPublic(t *testing.T, f *cmaFixture, c *controller.Controller) {
	t.Helper()
	owner, err := c.ManagedSession(context.Background(), f.owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	status, err := c.Status(context.Background(), "supplied-run")
	if err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	source := f.source
	f.mu.Unlock()
	for _, value := range []string{string(encodedKPC(t, owner)), string(encodedKPC(t, status)), source} {
		if strings.Contains(value, cmaCapabilityMarker) || strings.Contains(value, cmsFakeAuthorization) {
			t.Fatal("private upload/API authority escaped through public owner/status/source")
		}
	}
}

func TestCPUAutomaticServicePendingReadyRestartAndOpaqueSource(t *testing.T) {
	f := cmaNew(t)
	ctx := context.Background()
	originalOther, err := f.c.ManagedSession(ctx, f.other.ID)
	if err != nil {
		t.Fatal(err)
	}
	originalBundle, err := f.c.FiniteBundle(ctx, f.owner.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	service, err := loadCPUManagedService(ctx, f.c, f.configFile)
	if err != nil {
		t.Fatal("automatic staging startup required source/input reference", err)
	}
	if f.starts.Load() != 0 || f.metadata.Load() != 0 {
		t.Fatal("loading performed provider IO before an owned claim")
	}
	t.Cleanup(service.close)
	f.pinController.Store(f.c)
	stop := cmaStartService(t, f.c, service)
	pending := cmaPending(t, f, f.c)
	// Setup receives ManagedStaging after the real claim, never the initial
	// ManagedSealed snapshot. Observed Input alone still cannot permit source.
	proposed, err := service.setup(ctx, pending, f.plan, nil)
	if err != nil || proposed.Source != (kaggle.PreparedSource{}) || proposed.QualifiedInput != nil || proposed.InputStaging == nil {
		t.Fatal("positive but unready Input generated source", err)
	}
	stop()
	service.close()
	cmaAssertPublic(t, f, f.c)
	f.pinController.Store(nil)
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := controller.Open(f.controllerConfig)
	if err != nil {
		t.Fatal("stopped service retained root lock", err)
	}
	defer reopened.Close()
	stopped, err := reopened.ManagedSession(ctx, f.owner.ID)
	if err != nil || stopped.ActiveInstance != "" || stopped.PreparedSource != nil || stopped.Phase != controller.ManagedStaging || !stopped.SlotHeld {
		t.Fatal("stop lost pending authority or failed to join", err)
	}
	starts, puts, creates := f.starts.Load(), f.puts.Load(), f.creates.Load()
	f.pinController.Store(reopened)
	f.ready.Store(true)
	resumed, err := loadCPUManagedService(ctx, reopened, f.configFile)
	if err != nil {
		t.Fatal(err)
	}
	defer resumed.close()
	stop = cmaStartService(t, reopened, resumed)
	var pinned controller.ManagedSession
	cmsWait(t, func() bool {
		pinned, err = reopened.ManagedSession(ctx, f.owner.ID)
		return err == nil && pinned.PreparedSource != nil && pinned.CandidateExecution != nil && pinned.ActiveInstance == ""
	})
	stop()
	if pinned.Phase != controller.ManagedSubmitting || pinned.Execution != nil || !pinned.SlotHeld || pinned.ExecutionTerminal || pinned.CandidateExecution.Version != 7 || f.saves.Load() != 1 || f.gets.Load() == 0 || f.starts.Load() != starts || f.puts.Load() != puts || f.creates.Load() != creates {
		t.Fatal("resume reuploaded/recreated/repushed or treated a candidate as execution")
	}
	f.mu.Lock()
	saved := f.source
	f.mu.Unlock()
	source, err := kaggle.ParseCPUPreparedSource(saved)
	if err != nil || source.SHA256 != pinned.PreparedSource.Digest || source.Binding.Input != *pinned.Input {
		t.Fatal("source pin not bound to retained original input", err)
	}
	f.cfg.Bootstrap.DeploymentBudgetBytes = 1 // Re-rendering would fail.
	cmsWrite(t, f.configFile, f.cfg)
	recovery, err := loadCPUManagedService(ctx, reopened, f.configFile)
	if err != nil {
		t.Fatal("pinned startup regenerated source", err)
	}
	defer recovery.close()
	recovered, err := recovery.setup(ctx, pinned, f.plan, &source)
	if err != nil || recovered.Source != source || recovered.InputStaging == nil || recovered.QualifiedInput != nil {
		t.Fatal("automatic mode or opaque original source lost", err)
	}
	cmaAssertPublic(t, f, reopened)
	other, err := reopened.ManagedSession(ctx, f.other.ID)
	if err != nil || !bytes.Equal(encodedKPC(t, originalOther), encodedKPC(t, other)) {
		t.Fatal("unselected owner changed", err)
	}
	bundle, err := reopened.FiniteBundle(ctx, f.owner.BundleID)
	if err != nil || !bytes.Equal(encodedKPC(t, originalBundle), encodedKPC(t, bundle)) {
		t.Fatal("restart changed original sealed rights/deadlines", err)
	}
}

func TestCPUAutomaticServiceRejectsStaticAndModeDriftAfterCheckpoint(t *testing.T) {
	for _, change := range []string{"dataset", "agent", "mode"} {
		t.Run(change, func(t *testing.T) {
			f := cmaNew(t)
			service, err := loadCPUManagedService(context.Background(), f.c, f.configFile)
			if err != nil {
				t.Fatal(err)
			}
			stop := cmaStartService(t, f.c, service)
			pending := cmaPending(t, f, f.c)
			stop()
			service.close()
			starts, puts, creates := f.starts.Load(), f.puts.Load(), f.creates.Load()
			switch change {
			case "dataset":
				f.cfg.InputStaging.Dataset.Title = "changed original dataset intent"
			case "agent":
				f.cfg.Bootstrap.AgentArtifact.Size++
			case "mode":
				f.cfg.InputStaging = nil
				profile, err := contracts.Digest(f.plan.Bundle.Bundle.KaggleCPU.Profile)
				if err != nil {
					t.Fatal(err)
				}
				f.cfg.Input = &cpuServiceInput{Ref: *pending.Input, BundleDigest: f.owner.BundleDigest, ProfileDigest: profile, Inventory: f.plan.Bundle.Bundle.Blobs}
			}
			cmsWrite(t, f.configFile, f.cfg)
			changed, err := loadCPUManagedService(context.Background(), f.c, f.configFile)
			if err == nil {
				defer changed.close()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- f.c.RunKaggleCPUSessions(ctx, changed.ownerID, changed.setup, changed.interval) }()
				select {
				case err = <-done:
					if err == nil || platform.IsPureCancellation(err) {
						t.Fatal("static/mode drift was accepted")
					}
				case <-time.After(5 * time.Second):
					cancel()
					select {
					case <-done:
					case <-time.After(5 * time.Second):
						t.Error("drift service did not join cancellation")
					}
					t.Fatal("static/mode drift did not fail before provider effects")
				}
			}
			owner, err := f.c.ManagedSession(context.Background(), f.owner.ID)
			if err != nil || owner.PreparedSource != nil || owner.Phase != controller.ManagedStaging || f.starts.Load() != starts || f.puts.Load() != puts || f.creates.Load() != creates || f.saves.Load() != 0 {
				t.Fatal("changed configuration altered original authority or caused an effect", err)
			}
		})
	}
}

// Actual production run() entry via the existing test helper, not a claim that
// a separately built binary or real provider/application has been qualified.
func TestCPUAutomaticProductionMainStopPendingThenResume(t *testing.T) {
	f := cmaNew(t)
	ctx := context.Background()
	originalOther, err := f.c.ManagedSession(ctx, f.other.ID)
	if err != nil {
		t.Fatal(err)
	}
	originalBundle, err := f.c.FiniteBundle(ctx, f.owner.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	pair := f.provider.TLS.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	keyFile := filepath.Join(t.TempDir(), "synthetic-server-key.pem")
	if err = os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0600); err != nil {
		t.Fatal(err)
	}
	policyFile := filepath.Join(t.TempDir(), "policy.json")
	cmsWrite(t, policyFile, f.controllerConfig.ResourcePolicy)
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	start := func() func() {
		args := []string{"-test.run=^TestFiniteMainEntryHelper$", "--", "--finite-main-helper", "--root", f.controllerConfig.Root, "--listen", "127.0.0.1:0", "--resource-policy", policyFile, "--ca", f.cfg.HTTP.CAFile, "--cert", f.cfg.HTTP.CAFile, "--key", keyFile, "--validator", executable, "--kaggle-cpu-service-config", f.configFile}
		command := exec.Command(executable, args...)
		var output bytes.Buffer
		command.Stdout, command.Stderr = &output, &output
		if err := command.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- command.Wait() }()
		var once sync.Once
		stop := func() {
			once.Do(func() {
				_ = command.Process.Signal(syscall.SIGTERM)
				var waitErr error
				select {
				case waitErr = <-done:
				case <-time.After(5 * time.Second):
					_ = command.Process.Kill()
					waitErr = <-done
				}
				if waitErr != nil {
					t.Error("production run() child failed to stop cleanly", waitErr)
				}
				if strings.Contains(output.String(), cmsFakeAuthorization) || strings.Contains(output.String(), cmaCapabilityMarker) {
					t.Error("private API/upload authority escaped child output")
				}
			})
		}
		t.Cleanup(stop)
		return stop
	}
	stop := start()
	// Seeing the second pending observation proves a previous owned operation
	// had time to finish; SIGTERM still joins any currently admitted operation.
	cmsWait(t, func() bool { return f.metadata.Load() >= 2 })
	stop()
	c, err := controller.Open(f.controllerConfig)
	if err != nil {
		t.Fatal("first main retained root lock", err)
	}
	firstController := c
	t.Cleanup(func() { firstController.Close() })
	pending, err := c.ManagedSession(ctx, f.owner.ID)
	if err != nil || pending.Input == nil || pending.Phase != controller.ManagedStaging || pending.PreparedSource != nil || pending.ActiveInstance != "" || !pending.SlotHeld || f.saves.Load() != 0 {
		t.Fatal("pending main stop lost original operation or rendered source", err)
	}
	cmaAssertPublic(t, f, c)
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	starts, puts, creates := f.starts.Load(), f.puts.Load(), f.creates.Load()
	f.ready.Store(true)
	stop = start()
	cmsWait(t, func() bool { return f.saves.Load() == 1 && f.gets.Load() >= 1 })
	stop()
	c, err = controller.Open(f.controllerConfig)
	if err != nil {
		t.Fatal("restarted main retained root lock", err)
	}
	defer c.Close()
	owner, err := c.ManagedSession(ctx, f.owner.ID)
	if err != nil || owner.PreparedSource == nil || owner.CandidateExecution == nil || owner.CandidateExecution.Version != 7 || owner.Execution != nil || owner.ActiveInstance != "" || !owner.SlotHeld || owner.ExecutionTerminal || f.saves.Load() != 1 || f.starts.Load() != starts || f.puts.Load() != puts || f.creates.Load() != creates {
		t.Fatal("restart repushed or lost source/candidate ownership", err)
	}
	other, err := c.ManagedSession(ctx, f.other.ID)
	if err != nil || !bytes.Equal(encodedKPC(t, originalOther), encodedKPC(t, other)) {
		t.Fatal("main mutated another owner", err)
	}
	bundle, err := c.FiniteBundle(ctx, f.owner.BundleID)
	if err != nil || !bytes.Equal(encodedKPC(t, originalBundle), encodedKPC(t, bundle)) {
		t.Fatal("main renewed sealed windows", err)
	}
	cmaAssertPublic(t, f, c)
}
