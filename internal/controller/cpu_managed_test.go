package controller

import (
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

type cmFixture struct {
	f                      *fcFixture
	owner                  ManagedSession
	env                    contracts.FiniteBundleEnvelope
	plan                   kaggle.StagePlan
	input                  kaggle.ProvisionedCPUInput
	source                 kaggle.PreparedSource
	server                 *httptest.Server
	saves, gets, blobReads atomic.Int64
	correlate              atomic.Int64 // 0=429, 1=exact, 2=wrong version
	expire                 atomic.Bool
	numericStatus          atomic.Bool // Numeric enum alone is deliberately unqualified.
	mu                     sync.Mutex
	savedSource            string
	files                  map[string][]byte
	names                  []string
	failBlob               string
	blockCorrelation       func(context.Context)
}

func cmNew(t *testing.T) *cmFixture {
	t.Helper()
	f := fcNew(t)
	fcSubmit(t, f.c, "managed-cpu", nil)
	owner, env := fcPlan(t, f)
	plan := kaggle.StagePlan{Key: owner.StageKey, Bundle: env, WorkersPerSession: owner.WorkersPerSession}
	digest, _ := contracts.Digest(env.Bundle.KaggleCPU.Profile)
	input := kaggle.ProvisionedCPUInput{Ref: kaggle.Ref{Owner: "inputs", Slug: "qualified-private", Version: 3, Private: true}, BundleDigest: env.BundleDigest, ProfileDigest: digest, Inventory: env.Bundle.Blobs}
	source, e := kaggle.GenerateNotebook(plan, kaggle.TrustedBootstrapSpec{Input: input, SubmissionKey: owner.SubmissionKey, InputRoot: "/input", AgentPath: "/input/agent", AgentArtifact: f.runtime.Executable, AgentVersion: "fixture", Runtimes: []agent.FiniteRuntimeBinding{{Reference: f.runtime, Argv: []string{"/input/runtime"}}}, PrivateRoot: "/private", SavedWorkingRoot: "/working", PublicationRoot: "/working/compact", MetadataDirectory: "/metadata", DeploymentBudgetBytes: 1 << 20, MaxArtifactBytes: 1 << 20})
	if e != nil {
		t.Fatal(e)
	}
	fixture := &cmFixture{f: f, owner: owner, env: env, plan: plan, input: input, source: source, files: map[string][]byte{}}
	fixture.server = httptest.NewTLSServer(http.HandlerFunc(fixture.serve))
	t.Cleanup(fixture.server.Close)
	return fixture
}
func (f *cmFixture) setup(_ context.Context, _ ManagedSession, _ kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
	source := f.source
	if pinned != nil {
		source = *pinned
	}
	return kaggle.CPUHTTPConfig{Endpoint: f.server.URL, Client: f.server.Client(), Authorize: func(r *http.Request) error { r.Header.Set("Authorization", "Bearer fake-managed-test"); return nil }, QualifiedInput: &f.input, Source: source, MaxSourceBytes: kaggle.MaxPreparedSourceBytes, MaxOutputBytes: 1 << 20, Owner: "owner", Slug: "private-managed"}, nil
}
func (f *cmFixture) serve(w http.ResponseWriter, r *http.Request) {
	reply := func(v any) { w.Header().Set("Content-Type", "application/json"); json.NewEncoder(w).Encode(v) }
	if r.URL.Path == "/download" {
		if r.Header.Get("Authorization") != "" {
			http.Error(w, "auth leak", 500)
			return
		}
		name := r.URL.Query().Get("name")
		f.mu.Lock()
		body, ok := f.files[name]
		fail := name == f.failBlob
		f.mu.Unlock()
		if strings.Contains(name, "/blobs/") {
			f.blobReads.Add(1)
		}
		if fail {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "partial output429", 429)
			return
		}
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Write(body)
		return
	}
	if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer fake-managed-test" {
		http.Error(w, "method/auth", 403)
		return
	}
	switch strings.TrimPrefix(r.URL.Path, "/v1/kernels.KernelsApiService/") {
	case "SaveKernel":
		f.saves.Add(1)
		var body struct {
			Text string `json:"text"`
		}
		json.NewDecoder(r.Body).Decode(&body)
		f.mu.Lock()
		f.savedSource = body.Text
		f.mu.Unlock()
		reply(map[string]any{"ref": "owner/private-managed", "versionNumber": 7, "kernelId": 99})
	case "GetKernel":
		f.gets.Add(1)
		if f.blockCorrelation != nil {
			f.blockCorrelation(r.Context())
			return
		}
		var request map[string]any
		json.NewDecoder(r.Body).Decode(&request)
		if request["versionLabel"] != "v7" {
			http.Error(w, "latest/mismatched version", 400)
			return
		}
		if f.correlate.Load() == 0 {
			http.Error(w, "correlation429", 429)
			return
		}
		f.mu.Lock()
		source := f.savedSource
		f.mu.Unlock()
		version := 7
		if f.correlate.Load() == 2 {
			version = 8
		}
		reply(map[string]any{"metadata": map[string]any{"id": 99, "ref": "owner/private-managed", "currentVersionNumber": version, "isPrivate": true, "enableGpu": false, "enableTpu": false, "enableInternet": false, "datasetDataSources": []string{"inputs/qualified-private"}}, "blob": map[string]any{"source": source, "language": "python", "kernelType": "script"}})
	case "GetKernelSessionStatus":
		if f.numericStatus.Load() {
			reply(map[string]any{"status": 2})
		} else {
			reply(map[string]any{"status": "COMPLETE"})
		}
	case "ListKernelSessionOutput":
		var request map[string]any
		json.NewDecoder(r.Body).Decode(&request)
		if request["versionLabel"] != "v7" {
			http.Error(w, "latest", 400)
			return
		}
		if f.expire.Load() && request["pageToken"] == "expired" {
			w.WriteHeader(410)
			reply(map[string]any{"files": []any{}})
			return
		}
		f.mu.Lock()
		files := []map[string]any{}
		for _, name := range f.names {
			files = append(files, map[string]any{"fileName": name, "url": f.server.URL + "/unused-inventory-url"})
		}
		f.mu.Unlock()
		reply(map[string]any{"files": files, "log": "ignored notebook log"})
	case "DownloadKernelOutput":
		var request map[string]any
		json.NewDecoder(r.Body).Decode(&request)
		if request["versionNumber"] != float64(7) {
			http.Error(w, "wrong version", 400)
			return
		}
		name, _ := request["filePath"].(string)
		w.Header().Set("Location", f.server.URL+"/download?name="+url.QueryEscape(name))
		w.WriteHeader(302)
	default:
		http.Error(w, "unexpected endpoint", 500)
	}
}
func cmAdvance(t *testing.T, c *Controller, fixture *cmFixture, setup ManagedCPUSetup, collect ManagedCollectionFunc) (ManagedSession, error) {
	t.Helper()
	msDue(t, c, fixture.owner.ID)
	return c.AdvanceKaggleCPUSession(context.Background(), setup, collect)
}
func TestManagedCPUOneSaveCandidateRestartPinnedSourceAndUnqualifiedStatusKeepsSlot(t *testing.T) {
	f := cmNew(t)
	f.numericStatus.Store(true) // Neither this raw enum nor member finals qualify terminal execution.
	ctx := context.Background()
	owner, e := cmAdvance(t, f.f.c, f, f.setup, f.f.c.CollectManagedOutputs)
	if e != nil || owner.Phase != ManagedStaged || owner.PreparedSource == nil {
		t.Fatal("source not pinned before stage", owner, e)
	}
	original := *owner.PreparedSource
	owner, e = cmAdvance(t, f.f.c, f, f.setup, f.f.c.CollectManagedOutputs)
	if e == nil || owner.Phase != ManagedSubmitting || owner.Execution != nil || owner.CandidateExecution == nil || owner.CandidateExecution.Version != 7 || !owner.SlotHeld || f.saves.Load() != 1 {
		t.Fatal("exact ambiguous candidate lost", owner, e)
	}
	if e = f.f.c.Close(); e != nil {
		t.Fatal(e)
	}
	c, e := Open(f.f.cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	f.correlate.Store(1)
	// Deliberately offer different source/config after restart. The wrapper must
	// use the retained source, including its original roots/binding, instead.
	changed := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		cfg, e := f.setup(ctx, owner, plan, pinned)
		cfg.Source.Text = "changed bootstrap must never run"
		cfg.Source.SHA256 = contracts.Hash([]byte(cfg.Source.Text))
		return cfg, e
	}
	owner, e = cmAdvance(t, c, f, changed, c.CollectManagedOutputs)
	if e != nil || owner.Phase != ManagedRunning || owner.Execution == nil || owner.Execution.Version != 7 || f.saves.Load() != 1 || *owner.PreparedSource != original {
		t.Fatal("restart rerendered/repushed source", owner, e)
	}
	// Supplied finite protocol evidence only: no Linux/Python/notebook execution.
	// Final-first listing exercises dependency fetch and preserves a good sibling
	// while the first member's candidate blob is temporarily unavailable.
	f.mu.Lock()
	for i, m := range f.env.Bundle.Members {
		inventory := finiteNoStart(f.env, m)
		if i == 0 {
			candidate, data := singleCandidate(*m.Work.Assignment, m.Work.Units[0])
			digest, _ := contracts.Digest(candidate)
			report := contracts.CandidateReport{Receipt: finiteReceipt(*m.Work.Assignment, "managed-candidate"), Candidate: candidate}
			f.files["compact/candidates/"+digest+".json"] = encoded(report)
			blob := "compact/blobs/" + candidate.Files[0].Artifact.Digest
			f.files[blob] = data
			f.failBlob = blob
			inventory.Reconciliation.ProcessStarted = true
			inventory.Reconciliation.Started = []string{m.Work.Units[0].UnitID}
			inventory.Reconciliation.CandidateDigests = []string{digest}
			inventory.Final.NeverStarted = nil
			inventory.Final.Completed = []string{m.Work.Units[0].UnitID}
		}
		name := "compact/finals/" + m.AssignmentDigest + ".json"
		f.files[name] = encoded(inventory)
		f.names = append(f.names, name)
	}
	f.mu.Unlock()
	beforeObservation := f.gets.Load()
	owner, e = cmAdvance(t, c, f, changed, c.CollectManagedOutputs)
	if e != nil || owner.ExecutionTerminal || !owner.SlotHeld || owner.Phase != ManagedCollecting || f.gets.Load() != beforeObservation {
		t.Fatal("unqualified numeric status manufactured terminal proof or fresh correlation", owner, e)
	}
	owner, e = cmAdvance(t, c, f, changed, c.CollectManagedOutputs)
	if e == nil {
		t.Fatal("partial429 hidden")
	}
	ack, e := c.FiniteAcknowledgment(ctx, owner.BundleDigest)
	if e != nil {
		t.Fatal(e)
	}
	finals := 0
	for _, m := range ack.Members {
		if m.FinalDigest != "" {
			finals++
		}
	}
	if finals != 1 {
		t.Fatal("independent final sibling blocked", ack)
	}
	f.mu.Lock()
	f.failBlob = ""
	f.mu.Unlock()
	owner, e = cmAdvance(t, c, f, changed, c.CollectManagedOutputs)
	if e != nil {
		t.Fatal(e)
	}
	owner, e = cmAdvance(t, c, f, changed, c.CollectManagedOutputs)
	if e != nil {
		t.Fatal(e)
	}
	if ingressCount(t, c, "owners") != 0 || ingressCount(t, c, "acceptances") != 0 || owner.ExecutionTerminal || !owner.SlotHeld || owner.CollectionComplete {
		t.Fatal("member finals fabricated external release/science", owner)
	}
	before := f.blobReads.Load()
	f.expire.Store(true)
	tx, e := c.db.Begin()
	if e != nil {
		t.Fatal(e)
	}
	stored, e := managedLoad(tx, owner.ID)
	if e != nil {
		t.Fatal(e)
	}
	stored.Phase = ManagedCollecting
	stored.Cursor = "expired"
	if e = managedSave(tx, stored); e != nil {
		t.Fatal(e)
	}
	tx.Commit()
	owner, e = cmAdvance(t, c, f, changed, c.CollectManagedOutputs)
	if !errors.Is(e, kaggle.ErrCursorExpired) || owner.Cursor != "" {
		t.Fatal("expired cursor persisted", owner, e)
	}
	owner, e = cmAdvance(t, c, f, changed, c.CollectManagedOutputs)
	if e != nil {
		t.Fatal(e)
	}
	owner, e = cmAdvance(t, c, f, changed, c.CollectManagedOutputs)
	if e != nil || f.blobReads.Load() != before {
		t.Fatal("ACKed payload reopened after cursor reset", e)
	}
	request := f.f.request
	request.RequestID = "second-managed"
	request.BundleID = "second-managed-bundle"
	// Restart does not restore fresh planning approval. Reapply it before
	// checking the independent held-slot constraint.
	if e = c.ConfigureKaggleCPUPlanning(ctx, f.f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.f.runtime}); e != nil {
		t.Fatal(e)
	}
	if _, e = c.CreateKaggleCPUSession(ctx, ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, request); !errors.Is(e, ErrManagedUnavailable) {
		t.Fatal("member finals freed notebook session slot", e)
	}
}

type cmRoundTripper func(*http.Request) (*http.Response, error)

func (fn cmRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }
func TestManagedCPUSourceAdmissionOneSlotAndChargedOrphanRetry(t *testing.T) {
	f := cmNew(t)
	var policy contracts.ResourcePolicy
	json.Unmarshal(encoded(f.f.cfg.ResourcePolicy), &policy)
	policy.Revision++
	policy.TransferSlots = 1
	ingressPolicyChange(t, f.f.c, policy)
	f.f.cfg.ResourcePolicy = &policy
	var before int64
	if e := f.f.c.db.QueryRow("SELECT bytes FROM controller_retained WHERE id=1").Scan(&before); e != nil {
		t.Fatal(e)
	}
	previousHook := f.f.c.testCommitBoundary
	defer func() { f.f.c.testCommitBoundary = previousHook }()
	published := 0
	f.f.c.testCommitBoundary = func(operation string, committed bool) error {
		if previousHook != nil {
			if err := previousHook(operation, committed); err != nil {
				return err
			}
		}
		if operation != "artifact-publication" || !committed {
			return nil
		}
		// Commit has released its SQL transaction. Fault ownership only after
		// this exact source is verified, catalogued and charged, before pinning.
		var count int
		if err := f.f.c.db.QueryRow("SELECT count(*) FROM artifacts WHERE digest=?", f.source.SHA256).Scan(&count); err != nil {
			return err
		}
		if count != 1 {
			return nil
		}
		published++
		tx, err := f.f.c.db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		current, err := managedLoad(tx, f.owner.ID)
		if err != nil {
			return err
		}
		current.OperationRevision++
		if err = managedSave(tx, current); err != nil {
			return err
		}
		return tx.Commit()
	}
	failed, faultErr := cmAdvance(t, f.f.c, f, f.setup, nil)
	f.f.c.testCommitBoundary = previousHook
	if !errors.Is(faultErr, ErrManagedInvalid) || published != 1 || failed.PreparedSource != nil {
		t.Fatal("post-publication source pin fault did not occur", published, faultErr)
	}
	if f.saves.Load() != 0 || ingressCount(t, f.f.c, "assignment_output_blobs") != 0 {
		t.Fatal("source used output credit or provider side effect")
	}
	var count int
	var retained int64
	if e := f.f.c.db.QueryRow("SELECT count(*) FROM artifacts WHERE digest=?", f.source.SHA256).Scan(&count); e != nil || count != 1 {
		t.Fatal("verified orphan source not retained", count, e)
	}
	if e := f.f.c.db.QueryRow("SELECT bytes FROM controller_retained WHERE id=1").Scan(&retained); e != nil || retained-before != int64(len(f.source.Text)) {
		t.Fatal("orphan source was not fully charged", retained-before, e)
	}
	if e := f.f.c.Close(); e != nil {
		t.Fatal(e)
	}
	c, e := Open(f.f.cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	owner, e := cmAdvance(t, c, f, f.setup, nil)
	if e != nil || owner.PreparedSource == nil || owner.Phase != ManagedStaged {
		t.Fatal("single-slot preparation failed", owner, e)
	}
	var after int64
	if e = c.db.QueryRow("SELECT bytes FROM controller_retained WHERE id=1").Scan(&after); e != nil {
		t.Fatal(e)
	}
	if after != retained || f.saves.Load() != 0 || ingressCount(t, c, "assignment_output_blobs") != 0 {
		t.Fatal("source retry double charged, dispatched or used output credit", retained, after)
	}
}
func TestManagedCPUSourceCapacityDeniedBeforeProviderIO(t *testing.T) {
	f := cmNew(t)
	var policy contracts.ResourcePolicy
	json.Unmarshal(encoded(f.f.cfg.ResourcePolicy), &policy)
	policy.Revision++
	policy.TransferSlots = 1
	policy.TransferReservation.SpoolBytes = 1
	ingressPolicyChange(t, f.f.c, policy)
	owner, e := cmAdvance(t, f.f.c, f, f.setup, nil)
	if !errors.Is(e, ErrControllerCapacity) || owner.PreparedSource != nil || f.saves.Load() != 0 || f.gets.Load() != 0 {
		t.Fatal("source bypassed current admission", owner, e)
	}
	var found int
	f.f.c.db.QueryRow("SELECT count(*) FROM artifacts WHERE digest=?", f.source.SHA256).Scan(&found)
	if found != 0 || ingressCount(t, f.f.c, "assignment_output_blobs") != 0 {
		t.Fatal("denied source exposed catalog/output credit")
	}
}
func TestManagedCPUInvalidProposalCannotMutateRetainedPointers(t *testing.T) {
	f := cmNew(t)
	if _, e := cmAdvance(t, f.f.c, f, f.setup, nil); e != nil {
		t.Fatal(e)
	}
	if _, e := cmAdvance(t, f.f.c, f, f.setup, nil); e == nil {
		t.Fatal("fixture must retain unknown v7")
	}
	msDue(t, f.f.c, f.owner.ID)
	claimed, _, e := f.f.c.managedClaimKind(context.Background(), fixedCPUPlannedKind)
	if e != nil {
		t.Fatal(e)
	}
	original := *claimed.PreparedSource
	_, e = f.f.c.managedFinish(context.Background(), claimed, func(proposed *ManagedSession) error {
		proposed.CandidateExecution.Version = 8
		proposed.PreparedSource.Digest = contracts.Hash([]byte("foreign"))
		return errors.New("invalid v8 proposal")
	}, nil)
	if e == nil {
		t.Fatal("invalid proposal accepted")
	}
	saved, e := f.f.c.ManagedSession(context.Background(), claimed.ID)
	if e != nil || saved.CandidateExecution.Version != 7 || *saved.PreparedSource != original {
		t.Fatal("shallow pointer mutation survived rejection", saved, e)
	}
}
func TestManagedCPUCloseAfterSavePreservesCandidateAndSource(t *testing.T) {
	f := cmNew(t)
	if _, e := cmAdvance(t, f.f.c, f, f.setup, nil); e != nil {
		t.Fatal(e)
	}
	entered := make(chan struct{})
	cancelled := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	f.blockCorrelation = func(context.Context) { close(entered); <-release }
	heldSetup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		cfg, e := f.setup(ctx, owner, plan, pinned)
		client := *cfg.Client
		base := client.Transport
		client.Transport = cmRoundTripper(func(r *http.Request) (*http.Response, error) {
			response, err := base.RoundTrip(r)
			if strings.HasSuffix(r.URL.Path, "/GetKernel") && r.Context().Err() != nil {
				close(cancelled)
				<-release
			}
			return response, err
		})
		cfg.Client = &client
		return cfg, e
	}
	result := make(chan error, 1)
	go func() { _, e := cmAdvance(t, f.f.c, f, heldSetup, nil); result <- e }()
	<-entered
	closed := make(chan error, 1)
	go func() { closed <- f.f.c.Close() }()
	<-cancelled
	select {
	case e := <-closed:
		t.Fatal("authority released with live correlationIO", e)
	default:
	}
	if other, e := Open(f.f.cfg); e == nil {
		other.Close()
		t.Fatal("second authority opened")
	}
	unblock()
	if e := <-result; e == nil {
		t.Fatal("cancelled correlation succeeded")
	}
	if e := <-closed; e != nil {
		t.Fatal(e)
	}
	c, e := Open(f.f.cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	owner, e := c.ManagedSession(context.Background(), f.owner.ID)
	if e != nil || owner.PreparedSource == nil || owner.CandidateExecution == nil || owner.CandidateExecution.Version != 7 || owner.Execution != nil || owner.Phase != ManagedSubmitting || !owner.SlotHeld {
		t.Fatal("Close erased exact ambiguity", owner, e)
	}
}
