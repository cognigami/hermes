package controller

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

type mcPage struct {
	page kaggle.OutputPage
	err  error
}
type mcProvider struct {
	files      map[string][]byte
	pages      []mcPage
	opens      map[string]int
	lists      int
	execution  kaggle.Ref
	intent     kaggle.SubmissionIntent
	terminal   bool
	submitHook func(context.Context) error
	openHook   func(context.Context, string) (io.ReadCloser, error)
}

func mcFake() *mcProvider {
	return &mcProvider{files: map[string][]byte{}, opens: map[string]int{}, execution: kaggle.Ref{Owner: "local-fixture", Slug: "execution", Version: 1, Private: true}, terminal: true}
}
func (p *mcProvider) Kind() string { return kaggle.FakeNativeDarwin }
func (p *mcProvider) Stage(_ context.Context, s kaggle.StagePlan) (kaggle.StageResult, error) {
	ref := kaggle.Ref{Owner: "local-fixture", Slug: "input", Version: 1, Private: true}
	return kaggle.StageResult{Key: s.Key, BundleDigest: s.Bundle.BundleDigest, Input: &ref, Ready: true}, nil
}
func (p *mcProvider) Submit(ctx context.Context, i kaggle.SubmissionIntent) (kaggle.SubmissionResult, error) {
	p.intent = i
	if p.submitHook != nil {
		if err := p.submitHook(ctx); err != nil {
			return kaggle.SubmissionResult{}, err
		}
	}
	return kaggle.SubmissionResult{Key: i.Key, BundleDigest: i.Stage.Bundle.BundleDigest, Disposition: kaggle.Found, Execution: &p.execution}, nil
}
func (p *mcProvider) ResolveSubmission(ctx context.Context, i kaggle.SubmissionIntent) (kaggle.SubmissionResult, error) {
	return p.Submit(ctx, i)
}
func (p *mcProvider) Observe(_ context.Context, ref kaggle.Ref) (kaggle.Observation, error) {
	return kaggle.Observation{Execution: ref, SubmissionKey: p.intent.Key, BundleDigest: p.intent.Stage.Bundle.BundleDigest, Terminal: p.terminal}, nil
}
func (p *mcProvider) ListOutputs(_ context.Context, ref kaggle.Ref, cursor string) (kaggle.OutputPage, error) {
	if ref != p.execution {
		return kaggle.OutputPage{}, errors.New("wrong exact version requested")
	}
	p.lists++
	if len(p.pages) == 0 {
		return kaggle.OutputPage{Cursor: cursor}, nil
	}
	item := p.pages[0]
	p.pages = p.pages[1:]
	return item.page, item.err
}
func (p *mcProvider) OpenOutput(ctx context.Context, ref kaggle.Ref, name string) (io.ReadCloser, error) {
	if ref != p.execution {
		return nil, errors.New("wrong exact version opened")
	}
	p.opens[name]++
	if p.openHook != nil {
		return p.openHook(ctx, name)
	}
	b, ok := p.files[name]
	if !ok {
		return nil, os.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}
func mcStep(t *testing.T, c *Controller, p *mcProvider, collect ManagedCollectionFunc) (ManagedSession, error) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		owner, err := c.AdvanceManagedSession(context.Background(), p, collect)
		if !errors.Is(err, ErrManagedUnavailable) {
			return owner, err
		}
		select {
		case <-deadline.C:
			t.Fatal("managed operation did not become due")
		case <-ticker.C:
		}
	}
}
func mcReady(t *testing.T, c *Controller, p *mcProvider) {
	t.Helper()
	for i := 0; i < 3; i++ {
		if _, err := mcStep(t, c, p, c.CollectManagedOutputs); err != nil {
			t.Fatal(err)
		}
	}
}
func mcOwner(t *testing.T, f *finiteFixture) (ManagedSession, contracts.FiniteBundleEnvelope) {
	t.Helper()
	owner, err := f.c.CreateManagedSession(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 2}, f.request)
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := f.c.FiniteBundle(context.Background(), owner.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	return owner, envelope
}
func mcSize(value int64) *int64 { return &value }
func mcFile(t *testing.T, p *mcProvider, name string, b []byte) kaggle.OutputEntry {
	t.Helper()
	p.files[name] = b
	return kaggle.OutputEntry{Path: name, Size: mcSize(int64(len(b)))}
}
func mcCandidate(t *testing.T, p *mcProvider, root string, m contracts.FiniteMember) (kaggle.OutputEntry, string) {
	t.Helper()
	report, digest := finiteTestCandidate(t, root, m)
	file := report.Candidate.Files[0]
	data, err := os.ReadFile(filepath.Join(root, "blobs", file.Artifact.Digest))
	if err != nil {
		t.Fatal(err)
	}
	p.files["blobs/"+file.Artifact.Digest] = data
	return mcFile(t, p, "candidates/"+digest+".json", encoded(report)), "blobs/" + file.Artifact.Digest
}
func ScenarioManagedCollectionGoodPrefixRateLimitRestartAndReplay(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	original, envelope := mcOwner(t, f)
	p := mcFake()
	root := finiteTestOutput(t, envelope)
	a, blobA := mcCandidate(t, p, root, envelope.Bundle.Members[0])
	b, _ := mcCandidate(t, p, root, envelope.Bundle.Members[1])
	goodB := append([]byte(nil), p.files[b.Path]...)
	rateLimit := errors.New("fake 429: retry later")
	p.files[b.Path] = []byte("{")
	badB := b
	badB.Size = mcSize(1)
	p.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{a, badB}, Cursor: "page-1", RetryAfter: 100 * time.Millisecond}, err: rateLimit}}
	mcReady(t, f.c, p)
	after, err := mcStep(t, f.c, p, f.c.CollectManagedOutputs)
	if !errors.Is(err, rateLimit) || after.Cursor != "" {
		t.Fatalf("partial page progress: %+v %v", after, err)
	}
	ack, err := f.c.FiniteAcknowledgment(context.Background(), envelope.BundleDigest)
	if err != nil || finiteRawCount(ack) != 1 {
		t.Fatalf("good prefix lost: %+v %v", ack, err)
	}
	if p.opens[blobA] != 1 {
		t.Fatal("good artifact not streamed once", p.opens)
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reopened.Close() })
	f.c = reopened
	retained, err := f.c.ManagedSession(context.Background(), original.ID)
	if err != nil || retained.Cursor != "" || retained.Execution == nil || *retained.Execution != p.execution {
		t.Fatalf("restart changed owner: %+v %v", retained, err)
	}
	p.files[b.Path] = goodB
	p.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{a, b}, Cursor: "page-1", RetryAfter: 100 * time.Millisecond}, err: rateLimit}}
	after, err = mcStep(t, f.c, p, f.c.CollectManagedOutputs)
	if !errors.Is(err, rateLimit) || after.Cursor != "page-1" || after.CollectionComplete {
		t.Fatalf("usable entries+429 not saved: %+v %v", after, err)
	}
	ack, err = f.c.FiniteAcknowledgment(context.Background(), envelope.BundleDigest)
	if err != nil || finiteRawCount(ack) != 2 {
		t.Fatalf("current ACK regressed on request replay: %+v %v", ack, err)
	}
	if p.opens[blobA] != 1 {
		t.Fatal("replayed raw payload was read/hashed again", p.opens)
	}
	p.pages = []mcPage{{page: kaggle.OutputPage{Cursor: "page-1", Complete: true}}}
	after, err = mcStep(t, f.c, p, f.c.CollectManagedOutputs)
	if err != nil || after.Phase != ManagedUnresolved || !after.CollectionComplete {
		t.Fatalf("provider completion fabricated final proof: %+v %v", after, err)
	}
	if ingressCount(t, f.c, "owners") != 2 || ingressCount(t, f.c, "allocation_reservations") != 2 || ingressCount(t, f.c, "acceptances") != 0 {
		t.Fatal("platform completion released ownership or fabricated acceptance")
	}
}
func ScenarioManagedCollectionRejectsUnboundInventoryBeforeOpening(t *testing.T, constructors HTTPConstructors) {
	for _, kind := range []string{"path", "oversize", "wrong-version", "latest", "stale-operation", "wrong-bundle"} {
		t.Run(kind, func(t *testing.T) {
			f := newFiniteFixture(t, constructors)
			_, env := mcOwner(t, f)
			p := mcFake()
			root := finiteTestOutput(t, env)
			entry, _ := mcCandidate(t, p, root, env.Bundle.Members[0])
			switch kind {
			case "path":
				entry.Path = "logs/credentials.json"
			case "oversize":
				entry.Size = mcSize(contracts.MaxMetadataBytes + 1)
			}
			p.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{entry}, Cursor: "next"}}}
			mcReady(t, f.c, p)
			callback := func(ctx context.Context, owner ManagedSession, provider kaggle.Provider) (ManagedCollectionProgress, error) {
				if kind == "wrong-version" || kind == "latest" {
					ref := *owner.Execution
					ref.Version++
					if kind == "latest" {
						ref.Version = 0
					}
					owner.Execution = &ref
				}
				if kind == "stale-operation" {
					owner.OperationRevision++
				}
				if kind == "wrong-bundle" {
					owner.BundleDigest = contracts.Hash([]byte("other"))
				}
				return f.c.CollectManagedOutputs(ctx, owner, provider)
			}
			after, err := mcStep(t, f.c, p, callback)
			if err == nil || after.Cursor != "" || len(p.opens) != 0 {
				t.Fatalf("untrusted output opened/advanced: %+v %v %v", after, err, p.opens)
			}
		})
	}
}
func ScenarioManagedCollectionCancellationClosesMetadataBeforeReturn(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	_, env := mcOwner(t, f)
	p := mcFake()
	root := finiteTestOutput(t, env)
	entry, _ := mcCandidate(t, p, root, env.Bundle.Members[0])
	p.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{entry}, Cursor: "never-commit"}}}
	mcReady(t, f.c, p)
	reader, writer := io.Pipe()
	defer writer.Close()
	callback := func(ctx context.Context, owner ManagedSession, provider kaggle.Provider) (ManagedCollectionProgress, error) {
		bounded, cancel := context.WithCancel(ctx)
		defer cancel()
		p.openHook = func(context.Context, string) (io.ReadCloser, error) { cancel(); return reader, nil }
		return f.c.CollectManagedOutputs(bounded, owner, provider)
	}
	after, err := mcStep(t, f.c, p, callback)
	if err == nil || after.Cursor != "" {
		t.Fatalf("canceled metadata advanced: %+v %v", after, err)
	}
	if _, err = writer.Write([]byte("must-not-be-read")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("metadata stream still live after operation: %v", err)
	}
	ack, err := f.c.FiniteAcknowledgment(context.Background(), env.BundleDigest)
	if err != nil || finiteRawCount(ack) != 0 {
		t.Fatalf("canceled metadata got ACK: %+v %v", ack, err)
	}
}

func ScenarioManagedCollectionTruncationAndForeignCandidateHaveNoAck(t *testing.T, constructors HTTPConstructors) {
	for _, kind := range []string{"truncated", "foreign", "bundle-mismatch"} {
		t.Run(kind, func(t *testing.T) {
			f := newFiniteFixture(t, constructors)
			_, env := mcOwner(t, f)
			p := mcFake()
			root := finiteTestOutput(t, env)
			entry, _ := mcCandidate(t, p, root, env.Bundle.Members[0])
			if kind == "truncated" {
				(*entry.Size)++
			}
			if kind == "foreign" {
				var report contracts.CandidateReport
				if err := contracts.Decode(bytes.NewReader(p.files[entry.Path]), &report); err != nil {
					t.Fatal(err)
				}
				report.AssignmentID = "foreign-assignment"
				entry = mcFile(t, p, entry.Path, encoded(report))
			}
			if kind == "bundle-mismatch" {
				other := env
				other.Bundle.BundleID = "other-bundle"
				other.BundleDigest, _ = contracts.Digest(other.Bundle)
				entry = mcFile(t, p, "bundle.json", encoded(other))
			}
			p.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{entry}, Cursor: "next"}}}
			mcReady(t, f.c, p)
			after, err := mcStep(t, f.c, p, f.c.CollectManagedOutputs)
			ack, ackErr := f.c.FiniteAcknowledgment(context.Background(), env.BundleDigest)
			if err == nil || ackErr != nil || finiteRawCount(ack) != 0 || after.Cursor != "" {
				t.Fatalf("bad output got ACK/progress: %+v %+v %v %v", after, ack, err, ackErr)
			}
			for name := range p.opens {
				if strings.HasPrefix(name, "blobs/") {
					t.Fatal("foreign/truncated metadata reached artifact stream")
				}
			}
		})
	}
}

// The only provider here is a local scripted view over actual SDK exchange
// files. No remote API, fabricated execution inventory or acceptance is used.
func ScenarioManagedCollectionActualSDKFinalFirstSharedOwner(t *testing.T, constructors HTTPConstructors) {
	if runtime.GOOS != "darwin" {
		t.Skip("actual native Darwin registration required")
	}
	binary := filepath.Join(t.TempDir(), "hermes-synthetic")
	build := exec.Command("go", "build", "-o", binary, "./cmd/hermes-synthetic")
	build.Dir = "../.."
	if b, err := build.CombinedOutput(); err != nil {
		t.Fatal(err, string(b))
	}
	data, err := os.ReadFile(binary)
	if err != nil {
		t.Fatal(err)
	}
	// Use the existing native fixture, but instantiate a separate authority with
	// explicitly sufficient byte/transfer policy for its real compiled runtime.
	base := newFiniteFixture(t, constructors)
	base.c.Close()
	pcy := *base.cfg.ResourcePolicy
	pcy.Hosts = append([]contracts.HostApproval(nil), pcy.Hosts...)
	pcy.Hosts[0].Limits.SpoolBytes = 256 << 20
	pcy.TransferReservation.SpoolBytes = 32 << 20
	cfg := base.cfg
	cfg.Root = filepath.Join(t.TempDir(), "actual-sdk-controller")
	cfg.ResourcePolicy = &pcy
	cfg.MaxArtifactBytes = 32 << 20
	cfg.Workers = []string{"worker"}
	pcy.Hosts[0].WorkerID = "worker"
	c, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	wire := workflowWire(t, constructors, c, nil)
	native := agent.Config{Root: filepath.Join(t.TempDir(), "native"), WorkerID: "worker", SessionID: "sdk-collection", HostID: "controller", Client: wire.worker, MaxArtifactBytes: 32 << 20, MaxConcurrent: 2}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err = agent.RegisterFiniteHost(ctx, native); err != nil {
		t.Fatal(err)
	}
	s := submission("managed-sdk")
	s.Units = s.Units[:2]
	s.Packages = s.Packages[:1]
	second := s.Packages[0]
	second.PackageID = "second"
	second.Units = append([]contracts.UnitRef(nil), second.Units[1:]...)
	s.Packages[0].Units = s.Packages[0].Units[:1]
	s.Packages = append(s.Packages, second)
	if err = wire.operator.Do(ctx, "POST", "/v1/runs", s, nil); err != nil {
		t.Fatal(err)
	}
	artifact := contracts.Artifact{Digest: contracts.Hash(data), Size: int64(len(data)), MediaType: "application/octet-stream"}
	if err = c.PublishArtifact(ctx, artifact.Digest, artifact.Size, "", bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	isa, _ := finiteBaseline(runtime.GOARCH)
	ref := contracts.FiniteRuntimeRef{Runtime: cfg.Runtime, GOOS: "darwin", GOARCH: runtime.GOARCH, ISABaseline: isa, Executable: artifact}
	if err = c.ConfigureFiniteRuntimes(ctx, []contracts.FiniteRuntimeRef{ref}); err != nil {
		t.Fatal(err)
	}
	request := base.request
	request.RequestID = "managed-sdk-seal"
	request.BundleID = "managed-sdk-bundle"
	request.WorkerID = native.WorkerID
	request.SessionID = native.SessionID
	owner, err := c.CreateManagedSession(ctx, ManagedConfig{MaxSessions: 1, WorkersPerSession: 2}, request)
	if err != nil {
		t.Fatal(err)
	}
	envelope, err := c.FiniteBundle(ctx, owner.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	source := finiteTestOutput(t, envelope)
	if err = os.WriteFile(filepath.Join(source, "blobs", artifact.Digest), data, 0600); err != nil {
		t.Fatal(err)
	}
	p := mcFake()
	native.Client = nil
	p.submitHook = func(ctx context.Context) error {
		if err := agent.RunFinite(ctx, agent.FiniteConfig{Config: native, BundleDirectory: source, Runtimes: []agent.FiniteRuntimeBinding{{Reference: ref, Argv: []string{binary}}}}, envelope); err != nil {
			return err
		}
		output := filepath.Join(native.Root, "exchange", owner.BundleID)
		for _, directory := range []string{"blobs", "candidates", "finals"} {
			entries, err := os.ReadDir(filepath.Join(output, directory))
			if err != nil {
				return err
			}
			for _, entry := range entries {
				b, err := os.ReadFile(filepath.Join(output, directory, entry.Name()))
				if err != nil {
					return err
				}
				p.files[directory+"/"+entry.Name()] = b
			}
		}
		return nil
	}
	mcReady(t, c, p) // Submit actually runs the fixed SDK once before observation.
	first, secondMember := envelope.Bundle.Members[0], envelope.Bundle.Members[1]
	finalAName, finalBName := "finals/"+first.AssignmentDigest+".json", "finals/"+secondMember.AssignmentDigest+".json"
	var finalA, finalB contracts.FiniteFinalInventory
	if err = contracts.Decode(bytes.NewReader(p.files[finalAName]), &finalA); err != nil {
		t.Fatal(err)
	}
	if err = contracts.Decode(bytes.NewReader(p.files[finalBName]), &finalB); err != nil {
		t.Fatal(err)
	}
	candidateAName := "candidates/" + finalA.Reconciliation.CandidateDigests[0] + ".json"
	candidateBName := "candidates/" + finalB.Reconciliation.CandidateDigests[0] + ".json"
	var candidateA, candidateB contracts.CandidateReport
	if err = contracts.Decode(bytes.NewReader(p.files[candidateAName]), &candidateA); err != nil {
		t.Fatal(err)
	}
	if err = contracts.Decode(bytes.NewReader(p.files[candidateBName]), &candidateB); err != nil {
		t.Fatal(err)
	}
	blobA, blobB := "blobs/"+candidateA.Candidate.Files[0].Artifact.Digest, "blobs/"+candidateB.Candidate.Files[0].Artifact.Digest
	missing := p.files[blobA]
	delete(p.files, blobA)
	// Session-output inventory may omit lengths even for genuine SDK metadata.
	entryA := kaggle.OutputEntry{Path: finalAName}
	entryB := kaggle.OutputEntry{Path: candidateBName}
	p.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{entryA, entryB}, Cursor: "prefix"}}}
	after, err := mcStep(t, c, p, c.CollectManagedOutputs)
	ack, ackErr := c.FiniteAcknowledgment(ctx, envelope.BundleDigest)
	if err == nil || ackErr != nil || finiteRawCount(ack) != 1 || after.Cursor != "" || ingressCount(t, c, "owners") != 2 {
		t.Fatalf("failed first final starved usable member or released ownership: %+v %+v %v %v", after, ack, err, ackErr)
	}
	if p.opens[blobB] != 1 {
		t.Fatal("usable sibling was not streamed")
	}
	p.files[blobA] = missing
	p.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{entryA, entryB}, Cursor: "prefix"}}}
	if after, err = mcStep(t, c, p, c.CollectManagedOutputs); err != nil || after.Cursor != "prefix" {
		t.Fatalf("on-demand final dependencies: %+v %v", after, err)
	}
	if p.opens[blobB] != 1 {
		t.Fatal("ACKed sibling payload reread")
	}
	p.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{{Path: finalBName}}, Cursor: "done", Complete: true}}}
	after, err = mcStep(t, c, p, c.CollectManagedOutputs)
	if err != nil || after.Phase != ManagedClosed || after.ID != owner.ID || after.Cursor != "done" || ingressCount(t, c, "owners") != 0 || ingressCount(t, c, "acceptances") != 0 {
		t.Fatalf("genuine shared-owner final collection: %+v %v", after, err)
	}
	ack, err = c.FiniteAcknowledgment(ctx, envelope.BundleDigest)
	if err != nil || finiteRawCount(ack) != 2 {
		t.Fatalf("final ACK: %+v %v", ack, err)
	}
	for _, member := range ack.Members {
		if member.FinalDigest == "" {
			t.Fatal("closed without ordinary final ACK")
		}
	}
}
