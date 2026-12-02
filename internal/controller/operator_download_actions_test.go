package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"hermes/internal/platform"
)

// Exercise a real protocol response through ordinary claimed CPU collection,
// never synthesize a collection-block row or an acceptance in SQL.
func operatorDownloadBlock(t *testing.T, f *cmFixture, mode string) {
	t.Helper()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/ListKernelSessionOutput") || r.Method != "POST" || r.Header.Get("Authorization") != "Bearer fake-managed-test" {
			t.Error("unexpected download-notice fixture operation")
			http.Error(w, "unexpected", 400)
			return
		}
		var request struct {
			UserName, KernelSlug, VersionLabel, PageToken string
			PageSize                                      int
		}
		if contracts.Decode(r.Body, &request) != nil || request.UserName != "owner" || request.KernelSlug != "private-managed" || request.VersionLabel != "v7" {
			t.Error("collection lost exact execution identity")
		}
		w.Header().Set("Content-Type", "application/json")
		if mode == "long-backoff" {
			w.Header().Set("Retry-After", "3600")
		}
		w.WriteHeader(429)
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(server.Close)
	f.server = server
	setup := f.setup
	if mode != "clean" && mode != "long-backoff" {
		setup = func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
			cfg, err := f.setup(ctx, owner, plan, pinned)
			if err != nil {
				return cfg, err
			}
			body := &drResponseBody{reader: strings.NewReader(`{}`)}
			if mode == "read" {
				body.readFailure = io.ErrUnexpectedEOF
			} else {
				body.closeFailure = errors.New("independent response close failure")
			}
			cfg.Client = &http.Client{Transport: drRoundTrip(func(r *http.Request) (*http.Response, error) {
				if !strings.HasSuffix(r.URL.Path, "/ListKernelSessionOutput") {
					t.Error("unexpected negative-fixture operation")
				}
				return &http.Response{StatusCode: 429, Header: http.Header{}, Body: body}, nil
			})}
			return cfg, nil
		}
	}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		_, err := f.f.c.AdvanceKaggleCPUSession(context.Background(), setup, f.f.c.CollectManagedOutputs)
		if !errors.Is(err, ErrManagedUnavailable) {
			if err == nil {
				t.Fatal("collection did not return its HTTP failure")
			}
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("CPU collection did not become due")
		case <-tick.C:
		}
	}
}
func operatorDownloadPublish(t *testing.T, f *cmFixture) {
	t.Helper()
	for _, member := range f.env.Bundle.Members {
		candidate, data := singleCandidate(*member.Work.Assignment, member.Work.Units[0])
		artifact := candidate.Files[0].Artifact
		if err := f.f.c.PublishFiniteArtifact(context.Background(), f.env.BundleDigest, member.AssignmentDigest, candidate.AssignmentID, artifact.Digest, artifact.Size, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		if _, err := f.f.c.ImportFiniteCandidate(context.Background(), f.env.BundleDigest, contracts.CandidateReport{Receipt: finiteReceipt(*member.Work.Assignment, "download-notice-"+candidate.AssignmentID), Candidate: candidate}); err != nil {
			t.Fatal(err)
		}
	}
}
func TestOperatorDownloadClean429WithoutDemandProjectsAndReplays(t *testing.T) {
	f := operatorCPU(t, "running", 0)
	c := f.f.c
	ctx := context.Background()
	operatorDownloadBlock(t, f, "clean")
	owner, err := c.ManagedSession(ctx, f.owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	beforeOwners := ingressCount(t, c, "owners")
	beforeAlloc := ingressCount(t, c, "allocation_reservations")
	var opens atomic.Int64
	c.store.TestObserveOpen = func(string) { opens.Add(1) }
	projected, err := c.ProjectManagedDownloadAction(ctx, owner.ID)
	if err != nil || !projected {
		t.Fatal("clean durable collection429 did not notify operator", err)
	}
	path, err := c.OperatorActionsPath()
	if err != nil {
		t.Fatal(err)
	}
	actions := operatorReadActions(t, path)
	if len(actions.Actions) != 1 {
		t.Fatal("automatic notice not aggregated exactly once")
	}
	a := actions.Actions[0]
	expected, _ := filepath.EvalSymlinks(filepath.Join(c.cfg.Root, "operator-downloads", owner.ID))
	if a.Kind != "manual_saved_outputs" || a.ReasonCode != "collection_http429" || a.OwnerID != owner.ID || a.BundleDigest != owner.BundleDigest || a.PreparedSourceDigest != owner.PreparedSource.Digest || a.ExecutionVersion != 7 || !a.ExecutionPrivate || a.NotebookURL != "https://www.kaggle.com/code/owner/private-managed" || a.Destination != expected || a.InventoryKnown == nil || *a.InventoryKnown || a.NeededOutputs != nil {
		t.Fatal("notice invented inventory or changed exact identity")
	}
	for _, dir := range []string{filepath.Dir(expected), expected} {
		info, e := os.Stat(dir)
		if e != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
			t.Fatal("automatic destination is not a private dedicated directory")
		}
	}
	// A manual request for this same bound destination must remain advisory and
	// compatible with automatic retry, without changing the first human marker.
	actions.Actions[0].HumanState = "downloaded"
	actions.Actions[0].ReasonCode = "operator_requested"
	body, err := json.Marshal(actions)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	if projected, err = c.ProjectManagedDownloadAction(ctx, owner.ID); err != nil || !projected {
		t.Fatal("same download request did not replay", err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(after, body) {
		t.Fatal("automatic replay changed first reason/human marker")
	}
	current, err := c.ManagedSession(ctx, owner.ID)
	if err != nil || !bytes.Equal(encoded(owner), encoded(current)) || ingressCount(t, c, "owners") != beforeOwners || ingressCount(t, c, "allocation_reservations") != beforeAlloc || opens.Load() != 0 {
		t.Fatal("advisory notice changed authority or read payloads", err)
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f.f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reopened.store.TestObserveOpen = func(string) { opens.Add(1) }
	if projected, err = reopened.ProjectManagedDownloadAction(ctx, owner.ID); err != nil || !projected {
		t.Fatal("durable notice did not replay after restart", err)
	}
	after, err = os.ReadFile(path)
	if err != nil || !bytes.Equal(after, body) || opens.Load() != 0 {
		t.Fatal("restart replaced advisory record or read payloads")
	}
}
func TestOperatorDownloadNoEligibleFactDoesNotTouchFiles(t *testing.T) {
	for _, kind := range []string{"no-fact", "hint-only", "read", "close", "local-candidates", "accepted", "full-final-ack"} {
		t.Run(kind, func(t *testing.T) {
			state := "running"
			if kind == "hint-only" {
				state = "candidate-only"
			}
			f := operatorCPU(t, state, 0)
			c := f.f.c
			if kind != "no-fact" && kind != "hint-only" {
				mode := "clean"
				if kind == "read" || kind == "close" {
					mode = kind
				}
				operatorDownloadBlock(t, f, mode)
			}
			switch kind {
			case "local-candidates", "accepted":
				operatorDownloadPublish(t, f)
				if kind == "accepted" {
					for range f.env.Bundle.Members {
						if err := c.validateNext(context.Background()); err != nil {
							t.Fatal(err)
						}
					}
				}
			case "full-final-ack":
				for _, member := range f.env.Bundle.Members {
					if _, err := c.ImportFiniteFinal(context.Background(), finiteNoStart(f.env, member)); err != nil {
						t.Fatal(err)
					}
				}
			}
			var opens atomic.Int64
			c.store.TestObserveOpen = func(string) { opens.Add(1) }
			projected, err := c.ProjectManagedDownloadAction(context.Background(), f.owner.ID)
			if err != nil || projected {
				t.Fatal("unqualified/locally recovered/final-complete owner caused notice", err)
			}
			path, _ := c.OperatorActionsPath()
			for _, name := range []string{path, path + ".lock", filepath.Join(c.cfg.Root, "operator-downloads")} {
				if _, err = os.Stat(name); !os.IsNotExist(err) {
					t.Fatal("no-action projection changed filesystem")
				}
			}
			if opens.Load() != 0 {
				t.Fatal("negative metadata projection opened payloads")
			}
		})
	}
}
func TestOperatorDownloadUnsafeDestinationAndBoundConflictPreserveState(t *testing.T) {
	for _, kind := range []string{"public-root", "public-parent", "symlink-parent", "symlink-leaf", "different-destination", "corrupt-file"} {
		t.Run(kind, func(t *testing.T) {
			f := operatorCPU(t, "running", 0)
			c := f.f.c
			operatorDownloadBlock(t, f, "clean")
			owner, err := c.ManagedSession(context.Background(), f.owner.ID)
			if err != nil {
				t.Fatal(err)
			}
			parent := filepath.Join(c.cfg.Root, "operator-downloads")
			file, _ := c.OperatorActionsPath()
			var prior []byte
			switch kind {
			case "public-root":
				if err = os.Chmod(c.cfg.Root, 0755); err != nil {
					t.Fatal(err)
				}
				defer os.Chmod(c.cfg.Root, 0700)
			case "public-parent":
				if err = os.Mkdir(parent, 0755); err != nil {
					t.Fatal(err)
				}
				if err = os.Chmod(parent, 0755); err != nil {
					t.Fatal(err)
				}
			case "symlink-parent":
				if err = os.Symlink(t.TempDir(), parent); err != nil {
					t.Fatal(err)
				}
			case "symlink-leaf":
				if err = os.Mkdir(parent, 0700); err != nil {
					t.Fatal(err)
				}
				if err = os.Symlink(t.TempDir(), filepath.Join(parent, owner.ID)); err != nil {
					t.Fatal(err)
				}
			case "different-destination":
				if ok, e := c.ProjectManagedDownloadAction(context.Background(), owner.ID); e != nil || !ok {
					t.Fatal(e)
				}
				actions := operatorReadActions(t, file)
				destination := t.TempDir()
				if err = os.Chmod(destination, 0700); err != nil {
					t.Fatal(err)
				}
				actions.Actions[0].Destination = destination
				prior, err = json.Marshal(actions)
				if err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(file, prior, 0600); err != nil {
					t.Fatal(err)
				}
			case "corrupt-file":
				prior = []byte(`{"actions":[`)
				if err = os.WriteFile(file, prior, 0600); err != nil {
					t.Fatal(err)
				}
			}
			ok, e := c.ProjectManagedDownloadAction(context.Background(), owner.ID)
			var fileErr *OperatorActionFileError
			if ok || !errors.As(e, &fileErr) || fileErr.Unwrap() == nil || strings.Contains(fileErr.Error(), c.cfg.Root) {
				t.Fatal("unsafe local state was not a safe pending file failure")
			}
			if prior != nil {
				after, e := os.ReadFile(file)
				if e != nil || !bytes.Equal(prior, after) {
					t.Fatal("failed projection replaced existing action data")
				}
			}
			if kind == "public-root" || kind == "public-parent" {
				dir := parent
				if kind == "public-root" {
					dir = c.cfg.Root
				}
				info, e := os.Stat(dir)
				if e != nil || info.Mode().Perm() != 0755 {
					t.Fatal("projection repaired directory permissions")
				}
			}
			after, e := c.ManagedSession(context.Background(), owner.ID)
			if e != nil || !bytes.Equal(encoded(owner), encoded(after)) {
				t.Fatal("file failure changed held ownership", e)
			}
		})
	}
}
func TestOperatorDownloadMetadataFailureIsNotFileFailure(t *testing.T) {
	f := operatorCPU(t, "running", 0)
	operatorDownloadBlock(t, f, "clean")
	if err := f.f.c.db.Close(); err != nil {
		t.Fatal(err)
	}
	ok, err := f.f.c.ProjectManagedDownloadAction(context.Background(), f.owner.ID)
	var fileErr *OperatorActionFileError
	if ok || err == nil || errors.As(err, &fileErr) {
		t.Fatal("database failure was treated as advisory file retry")
	}
}

func TestOperatorDownloadBatchLockedRetrySurvivesUnresolvedAndBackoffRestart(t *testing.T) {
	for _, mode := range []string{"unresolved", "long-backoff"} {
		t.Run(mode, func(t *testing.T) {
			state := "running"
			if mode == "unresolved" {
				state = "terminal"
			}
			f := operatorCPU(t, state, 0)
			c := f.f.c
			ctx := context.Background()
			blockMode := "clean"
			if mode == "long-backoff" {
				blockMode = mode
			}
			operatorDownloadBlock(t, f, blockMode)
			file, _ := c.OperatorActionsPath()
			lock, err := os.OpenFile(file+".lock", os.O_CREATE|os.O_RDWR, 0600)
			if err != nil {
				t.Fatal(err)
			}
			defer lock.Close()
			if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
				t.Fatal(err)
			}
			next, err := c.ProjectPendingDownloadActions(ctx, "")
			var fileErr *OperatorActionFileError
			if !errors.As(err, &fileErr) || next != "" {
				t.Fatal("locked batch did not retain pending cursor")
			}
			if mode == "unresolved" {
				// Supported collector fixture: supplied Complete after qualified exact
				// terminal proof, NOT a claim that actual CPUHTTP output inventory is complete.
				deadline := time.NewTimer(5 * time.Second)
				defer deadline.Stop()
				tick := time.NewTicker(time.Millisecond)
				defer tick.Stop()
				for {
					owner, e := c.AdvanceKaggleCPUSession(ctx, f.setup, func(context.Context, ManagedSession, kaggle.Provider) (ManagedCollectionProgress, error) {
						return ManagedCollectionProgress{Complete: true}, nil
					})
					if !errors.Is(e, ErrManagedUnavailable) {
						if e != nil || owner.Phase != ManagedUnresolved || !owner.CollectionComplete || !owner.ExecutionTerminal {
							t.Fatal("supported collector did not reach needed unresolved state", e)
						}
						break
					}
					select {
					case <-deadline.C:
						t.Fatal("completion fixture did not become due")
					case <-tick.C:
					}
				}
			}
			before, err := c.ManagedSession(ctx, f.owner.ID)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "long-backoff" && !before.NextDue.After(time.Now().Add(30*time.Minute)) {
				t.Fatal("actual RetryAfter was not durable")
			}
			if err = c.Close(); err != nil {
				t.Fatal(err)
			}
			c, err = Open(f.f.cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			forbidden := func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				t.Error("projection retry reopened provider setup")
				return kaggle.CPUHTTPConfig{}, errors.New("forbidden provider setup")
			}
			if _, err = c.AdvanceKaggleCPUSession(ctx, forbidden, nil); !errors.Is(err, ErrManagedUnavailable) {
				t.Fatal("needed unresolved/backed-off owner unexpectedly advanced", err)
			}
			signal := make(operatorLogSignal, 1)
			oldLog := log.Writer()
			log.SetOutput(signal)
			defer log.SetOutput(oldLog)
			running, cancel := context.WithCancel(ctx)
			done := make(chan struct{})
			var loopErr error
			go func() { loopErr = c.RunOperatorActions(running, time.Millisecond); close(done) }()
			defer func() {
				cancel()
				select {
				case <-done:
					if !platform.IsPureCancellation(loopErr) {
						t.Error("root projection loop did not cancel cleanly", loopErr)
					}
				case <-time.After(5 * time.Second):
					t.Error("root projection loop did not join")
				}
			}()
			select {
			case <-signal:
			case <-done:
				t.Fatal("locked file stopped root projection loop", loopErr)
			case <-time.After(5 * time.Second):
				t.Fatal("root loop did not observe pending local file failure")
			}
			if err = unix.Flock(int(lock.Fd()), unix.LOCK_UN); err != nil {
				t.Fatal(err)
			}
			deadline := time.NewTimer(5 * time.Second)
			defer deadline.Stop()
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			for {
				if _, err = os.Stat(file); err == nil {
					break
				}
				if !os.IsNotExist(err) {
					t.Fatal(err)
				}
				select {
				case <-done:
					t.Fatal("root loop stopped retrying", loopErr)
				case <-deadline.C:
					t.Fatal("root loop did not notify independently of provider due state")
				case <-tick.C:
				}
			}
			actions := operatorReadActions(t, file)
			if len(actions.Actions) != 1 || actions.Actions[0].OwnerID != before.ID {
				t.Fatal("root loop lost exact pending owner")
			}
			after, err := c.ManagedSession(ctx, before.ID)
			if err != nil || !bytes.Equal(encoded(before), encoded(after)) {
				t.Fatal("file retry changed durable execution authority", err)
			}
		})
	}
}

func TestOperatorDownloadBatchCurrentFactKeysetAdvancesWithoutEligibleActions(t *testing.T) {
	f := operatorCPU(t, "running", 0)
	c := f.f.c
	operatorDownloadBlock(t, f, "clean")
	// Selection-only metadata padding: no execution/source pin and therefore no
	// qualified action. These are not physical sessions or acceptance witnesses.
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for i := 0; i < 64; i++ {
		id := fmt.Sprintf("page-unbound-%03d", i)
		digest := contracts.Hash([]byte(id))
		bundleID := "bundle-" + id
		if _, err = tx.Exec(`INSERT INTO finite_exports(bundle_id,worker_id,session_id,admission_key,digest,manifest,admission_kind) VALUES(?,?,?,?,?,?,?)`, bundleID, id+"-worker", id+"-session", id, digest, []byte(`{}`), "kaggle_cpu4_planned"); err != nil {
			t.Fatal(err)
		}
		owner := ManagedSession{ID: id, BundleID: bundleID, BundleDigest: digest, ProviderKind: fixedCPUPlannedKind, Phase: ManagedUnresolved}
		if _, err = tx.Exec(`INSERT INTO managed_sessions(id,bundle_digest,phase,next_due,slot_held,active_instance,operation_revision,manifest,provider_kind) VALUES(?,?,?,0,0,'',0,?,?)`, id, digest, owner.Phase, encoded(owner), owner.ProviderKind); err != nil {
			t.Fatal(err)
		}
		member := f.env.Bundle.Members[0]
		if _, err = tx.Exec(`INSERT INTO managed_collection_blocks VALUES(?,?,?,?,?,?,?,429)`, id, member.Work.Assignment.AssignmentID, member.Work.Units[0].UnitID, encoded(kaggle.Ref{Owner: "synthetic", Slug: "unbound", Version: 7, Private: true}), digest, 1, "listing"); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	first, err := c.ProjectPendingDownloadActions(context.Background(), "")
	if err != nil || first != "page-unbound-062" {
		t.Fatal("full current-fact page did not return last scanned key", err)
	}
	file, _ := c.OperatorActionsPath()
	if len(operatorReadActions(t, file).Actions) != 1 {
		t.Fatal("unqualified padding projected requests")
	}
	before, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.ProjectPendingDownloadActions(context.Background(), first)
	if err != nil || second != "" {
		t.Fatal("short no-action second page did not wrap", err)
	}
	after, err := os.Stat(file)
	if err != nil || !os.SameFile(before, after) {
		t.Fatal("no-action scanned page rewrote file")
	}
	end, err := c.ProjectPendingDownloadActions(context.Background(), "page-unbound-063")
	if err != nil || end != "" {
		t.Fatal("EOF did not wrap", err)
	}
}
