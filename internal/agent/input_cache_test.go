package agent

import (
	"bytes"
	"context"
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type heldInputSource struct {
	ctx              context.Context
	entered, release chan struct{}
	once             sync.Once
	reader           io.Reader
}

func (r *heldInputSource) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.entered) })
	select {
	case <-r.release:
		return r.reader.Read(p)
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	}
}
func TestParallelConnectedAndFiniteInputAcquisitionShareOneCacheAttempt(t *testing.T) {
	h, a, ref, _ := reservationRunner(t, 1<<20)
	budget := *a.j.Work.Budget
	work := isolationWork("input-peer", budget, false)
	work.Package.Preparation = []contracts.Artifact{ref}
	work.Units[0].Inputs = []contracts.Artifact{ref}
	work.Assignment.PackageDigest, _ = contracts.Digest(*work.Package)
	b, err := h.receive(work)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	body := bytes.Repeat([]byte("x"), 1<<20)
	var gets, finiteCopies atomic.Int64
	a.cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(*http.Request) (*http.Response, error) {
		gets.Add(1)
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(&heldInputSource{ctx: ctx, entered: entered, release: release, reader: bytes.NewReader(body)})}, nil
	})}}
	first := startCacheOperation(func() error { return a.fetchInputs(ctx) })
	defer func() { cancel(); unblock(); _ = first.wait(t) }()
	shutdownAwait(t, entered)
	// A canceled second waiter has not entered the shared acquisition boundary:
	// no private copy, canonical publication, journal or reservation mutation.
	before, err := h.spool.Snapshot([]string{a.j.Work.Assignment.AssignmentID, b.j.Work.Assignment.AssignmentID})
	if err != nil {
		t.Fatal(err)
	}
	journalBefore, err := os.ReadFile(filepath.Join(b.cfg.Root, "journal.json"))
	if err != nil {
		t.Fatal(err)
	}
	canceled, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	err = b.inputCacheOnce(canceled, ref, func() error {
		finiteCopies.Add(1)
		return b.publishBlob(ctx, ref.Digest, ref.Size, bytes.NewReader(body))
	})
	stop()
	if err != context.DeadlineExceeded {
		t.Fatal("cache waiter ignored original cancellation", err)
	}
	after, err := h.spool.Snapshot([]string{a.j.Work.Assignment.AssignmentID, b.j.Work.Assignment.AssignmentID})
	if err != nil || after.TotalBytes != before.TotalBytes || after.Revision != before.Revision {
		t.Fatal("canceled acquisition changed aggregate reservations", err)
	}
	journalAfter, err := os.ReadFile(filepath.Join(b.cfg.Root, "journal.json"))
	if err != nil || !bytes.Equal(journalBefore, journalAfter) {
		t.Fatal("canceled acquisition changed journal", err)
	}
	second := startCacheOperation(func() error {
		return b.inputCacheOnce(ctx, ref, func() error {
			finiteCopies.Add(1)
			return b.publishBlob(ctx, ref.Digest, ref.Size, bytes.NewReader(body))
		})
	})
	defer func() { cancel(); unblock(); _ = second.wait(t) }()
	unblock()
	if err = first.wait(t); err != nil {
		t.Fatal(err)
	}
	if err = second.wait(t); err != nil {
		t.Fatal(err)
	}
	if gets.Load() != 1 || finiteCopies.Load() != 0 {
		t.Fatal("parallel connected/finite acquisition created duplicate physical cache publication")
	}
	for _, r := range []*runner{a, b} {
		if err = r.stage(ctx, filepath.Join(r.cfg.Root, "work")); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := h.spool.Snapshot([]string{a.j.Work.Assignment.AssignmentID, b.j.Work.Assignment.AssignmentID})
	if err != nil || snapshot.TotalBytes < 3*ref.Size {
		t.Fatal("shared cache hid either private physical copy", err)
	}
	var blobs int
	if err = h.spool.db.QueryRow("SELECT count(*) FROM spool_files WHERE key=?", "blob/"+ref.Digest).Scan(&blobs); err != nil || blobs != 1 {
		t.Fatal("shared cache was charged as duplicate logical blobs", err)
	}
}

// Small owned-operation helper for agent tests; completion is joined before
// teardown and root closure. No production lifecycle/control hook.
type agentCacheOperation struct {
	done chan struct{}
	err  error
}

func startCacheOperation(f func() error) *agentCacheOperation {
	o := &agentCacheOperation{done: make(chan struct{})}
	go func() { o.err = f(); close(o.done) }()
	return o
}
func (o *agentCacheOperation) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-o.done:
		return o.err
	case <-time.After(3 * time.Second):
		t.Error("owned cache acquisition failed to join")
		return context.DeadlineExceeded
	}
}

func TestInputCachePublicationCrashHelper(t *testing.T) {
	marker := -1
	for i, arg := range os.Args {
		if arg == "--input-cache-crash" {
			marker = i
			break
		}
	}
	if marker < 0 {
		return
	}
	if marker+1 >= len(os.Args) {
		os.Exit(2)
	}
	cfg := hostTestConfig(os.Args[marker+1])
	cfg.MaxArtifactBytes = 2 << 20
	h, err := openHost(cfg)
	if err != nil {
		os.Exit(2)
	}
	if h.initializeLocalSpool() != nil {
		os.Exit(2)
	}
	body := bytes.Repeat([]byte("x"), 1<<20)
	digest := contracts.Hash(body)
	// Exact real publication boundary: durable declared intent then synced
	// canonical bytes; the final verified-index commit has not happened yet.
	if h.spool.record(context.Background(), "blob/"+digest, int64(len(body)), "retained-cache", false) != nil {
		os.Exit(2)
	}
	if h.store.Publish(context.Background(), digest, int64(len(body)), bytes.NewReader(body)) != nil {
		os.Exit(2)
	}
	os.Exit(77)
}
func TestUnverifiedCanonicalInputRecoversOnlyAtAcquisitionBoundary(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		t.Run(map[bool]string{false: "complete", true: "corrupt"}[corrupt], func(t *testing.T) {
			root := t.TempDir()
			binary, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			command := exec.Command(binary, "-test.run=^TestInputCachePublicationCrashHelper$", "--", "--input-cache-crash", root)
			var exit *exec.ExitError
			if err = command.Run(); !errors.As(err, &exit) || exit.ExitCode() != 77 {
				t.Fatal("did not crash at canonical/verified boundary", err)
			}
			body := bytes.Repeat([]byte("x"), 1<<20)
			ref := contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/octet-stream"}
			if corrupt {
				if err = os.WriteFile(filepath.Join(root, "blobs", ref.Digest), bytes.Repeat([]byte("z"), len(body)), 0600); err != nil {
					t.Fatal(err)
				}
			}
			cfg := hostTestConfig(root)
			cfg.HostID = "host"
			cfg.MaxArtifactBytes = 2 << 20
			h, err := openHost(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			if err = h.initializeLocalSpool(); err != nil {
				t.Fatal(err)
			}
			budget := admissionBudget()
			if err = h.installBudget(budget); err != nil {
				t.Fatal(err)
			}
			h.admission.observe = func(string) (contracts.HostObservation, error) {
				return contracts.HostObservation{Resources: budget.Approval.Limits, AvailableSpoolBytes: 64 << 20}, nil
			}
			work := isolationWork("recovered-cache", budget, false)
			work.Package.Preparation = []contracts.Artifact{ref}
			work.Units[0].Inputs = []contracts.Artifact{ref}
			work.Assignment.PackageDigest, _ = contracts.Digest(*work.Package)
			r, err := h.receive(work)
			if err != nil {
				t.Fatal(err)
			}
			var gets, opens atomic.Int64
			r.cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(*http.Request) (*http.Response, error) {
				gets.Add(1)
				return nil, errors.New("canonical cache must not be masked by GET")
			})}}
			h.store.TestObserveOpen = func(string) { opens.Add(1) }
			err = r.fetchInputs(context.Background())
			if corrupt {
				if err == nil || gets.Load() != 0 {
					t.Fatal("corrupt canonical input was silently replaced/fetched", err)
				}
				return
			}
			if err != nil || gets.Load() != 0 || opens.Load() != 1 {
				t.Fatal("canonical boundary was not freshly verified once without GET", err)
			}
			if err = r.fetchInputs(context.Background()); err != nil || opens.Load() != 1 {
				t.Fatal("verified input reuse rehashed a historical payload", err)
			}
		})
	}
}
