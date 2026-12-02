package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	"hermes/internal/platform"
)

// The existing CPU fixture supplies inert approved artifacts and local TLS only.
// Real native validation, not SQL insertion of acceptance, resolves its members.
func operatorCPU(t *testing.T, state string, accepted int) *cmFixture {
	t.Helper()
	f := cmNew(t)
	ctx := context.Background()
	control := t.TempDir()
	if err := os.WriteFile(filepath.Join(control, "mode"), []byte("valid"), 0600); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	f.f.c.cfg.ValidatorArgv = []string{executable, "-test.run=^TestPerryValidatorProcess$", "--", control}
	// Keep this exact fixture execution RUNNING unless testing qualified terminal.
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/GetKernelSessionStatus") && state != "terminal" {
			if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer fake-managed-test" {
				t.Error("unexpected synthetic status authority")
				http.Error(w, "forbidden", 403)
				return
			}
			var request struct{ UserName, KernelSlug, VersionLabel string }
			if json.NewDecoder(r.Body).Decode(&request) != nil || request.UserName != "owner" || request.KernelSlug != "private-managed" || request.VersionLabel != "v7" {
				t.Error("status lost exact execution identity")
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "RUNNING"})
			return
		}
		f.serve(w, r)
	}))
	t.Cleanup(server.Close)
	f.server = server
	advance := func() (ManagedSession, error) {
		t.Helper()
		deadline := time.NewTimer(5 * time.Second)
		defer deadline.Stop()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			owner, e := f.f.c.AdvanceKaggleCPUSession(ctx, f.setup, f.f.c.CollectManagedOutputs)
			if !errors.Is(e, ErrManagedUnavailable) {
				return owner, e
			}
			select {
			case <-deadline.C:
				t.Fatal("synthetic CPU operation did not become due")
			case <-tick.C:
			}
		}
	}
	if state != "unbound" {
		if state != "candidate-only" {
			f.correlate.Store(1)
		}
		owner, e := advance()
		if e != nil || owner.Phase != ManagedStaged {
			t.Fatal("CPU source pin/stage failed", e)
		}
		owner, e = advance()
		if state == "candidate-only" {
			if e == nil || owner.Execution != nil || owner.CandidateExecution == nil {
				t.Fatal("fixture did not preserve unverified candidate")
			}
		} else {
			if e != nil || owner.Execution == nil || owner.Execution.Version != 7 || owner.PreparedSource == nil {
				t.Fatal("CPU exact private execution was not verified", e)
			}
			owner, e = advance()
			if e != nil || owner.ExecutionTerminal != (state == "terminal") || owner.SlotHeld == (state == "terminal") {
				t.Fatal("synthetic exact status did not produce intended logical state", e)
			}
		}
	}
	for i := 0; i < accepted; i++ {
		member := f.env.Bundle.Members[i]
		candidate, data := singleCandidate(*member.Work.Assignment, member.Work.Units[0])
		artifact := candidate.Files[0].Artifact
		if err = f.f.c.PublishFiniteArtifact(ctx, f.env.BundleDigest, member.AssignmentDigest, candidate.AssignmentID, artifact.Digest, artifact.Size, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		if _, err = f.f.c.ImportFiniteCandidate(ctx, f.env.BundleDigest, contracts.CandidateReport{Receipt: finiteReceipt(*member.Work.Assignment, member.Work.Assignment.AssignmentID+"-operator-action-candidate"), Candidate: candidate}); err != nil {
			t.Fatal(err)
		}
		if err = f.f.c.validateNext(ctx); err != nil {
			t.Fatal("native synthetic validator failed", err)
		}
		status, e := f.f.c.UnitStatus(ctx, member.Work.Assignment.RunID, candidate.UnitID)
		if e != nil || status.AcceptedCandidate == "" {
			t.Fatal("real validator did not accept original candidate", e)
		}
	}
	return f
}
func operatorReadActions(t *testing.T, path string) contracts.DownloadActions {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var actions contracts.DownloadActions
	if err = contracts.Decode(bytes.NewReader(body), &actions); err != nil || actions.Validate() != nil {
		t.Fatal("invalid projected action aggregate")
	}
	return actions
}
func TestOperatorCancellationProjectionExactRunningAdvisoryReplay(t *testing.T) {
	f := operatorCPU(t, "running", 2)
	c := f.f.c
	ctx := context.Background()
	owner, err := c.ManagedSession(ctx, f.owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	path, err := c.OperatorActionsPath()
	if err != nil || path != filepath.Join(c.cfg.Root, "operator-actions.json") {
		t.Fatal("action file was not controller-local", err)
	}
	beforeOwners := ingressCount(t, c, "owners")
	beforeAllocations := ingressCount(t, c, "allocation_reservations")
	var opens atomic.Int64
	c.store.TestObserveOpen = func(string) { opens.Add(1) }
	if err = c.ProjectOperatorCancellationActions(ctx); err != nil {
		t.Fatal(err)
	}
	actions := operatorReadActions(t, path)
	if len(actions.Actions) != 1 {
		t.Fatal("exact redundant notebook did not project one cancellation")
	}
	action := actions.Actions[0]
	if action.Kind != "manual_cancel_execution" || action.ReasonCode != "all_members_redundant" || action.OwnerID != owner.ID || action.BundleDigest != owner.BundleDigest || action.PreparedSourceDigest != owner.PreparedSource.Digest || action.ExecutionVersion != 7 || action.ExecutionOwner != owner.Execution.Owner || action.ExecutionSlug != owner.Execution.Slug || action.HumanState != "outstanding" || action.Destination != "" || action.InventoryKnown != nil || action.NeededOutputs != nil {
		t.Fatal("projection changed exact identity or fabricated download state")
	}
	for _, state := range []string{"cancel_requested", "resolved"} {
		actions.Actions[0].HumanState = state
		body, e := json.Marshal(actions)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(path, body, 0600); e != nil {
			t.Fatal(e)
		}
		if e = c.ProjectOperatorCancellationActions(ctx); e != nil {
			t.Fatal(e)
		}
		after, e := os.ReadFile(path)
		if e != nil || !bytes.Equal(body, after) {
			t.Fatal("projection overwrote human advisory state")
		}
	}
	after, err := c.ManagedSession(ctx, owner.ID)
	if err != nil || !bytes.Equal(encoded(owner), encoded(after)) || ingressCount(t, c, "owners") != beforeOwners || ingressCount(t, c, "allocation_reservations") != beforeAllocations {
		t.Fatal("projection or human marker changed execution/member accounting", err)
	}
	if opens.Load() != 0 {
		t.Fatal("metadata projection opened artifact payloads")
	}
}
func TestOperatorCancellationProjectionSkipsStillNeededOrUnqualified(t *testing.T) {
	for _, tc := range []struct {
		name     string
		accepted int
	}{{"running", 1}, {"unbound", 2}, {"candidate-only", 2}, {"terminal", 2}} {
		t.Run(tc.name, func(t *testing.T) {
			f := operatorCPU(t, tc.name, tc.accepted)
			c := f.f.c
			path, err := c.OperatorActionsPath()
			if err != nil {
				t.Fatal(err)
			}
			var opens atomic.Int64
			c.store.TestObserveOpen = func(string) { opens.Add(1) }
			if err = c.ProjectOperatorCancellationActions(context.Background()); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{path, path + ".lock"} {
				if _, err = os.Stat(name); !os.IsNotExist(err) {
					t.Fatal("ineligible notebook caused action-file side effects")
				}
			}
			if opens.Load() != 0 {
				t.Fatal("negative metadata projection opened payload bytes")
			}
		})
	}
}
func TestOperatorCancellationProjectionFileFailurePreservesPendingCondition(t *testing.T) {
	for _, kind := range []string{"locked", "corrupt", "public-root"} {
		t.Run(kind, func(t *testing.T) {
			f := operatorCPU(t, "running", 2)
			c := f.f.c
			ctx := context.Background()
			path, err := c.OperatorActionsPath()
			if err != nil {
				t.Fatal(err)
			}
			original, err := c.ManagedSession(ctx, f.owner.ID)
			if err != nil {
				t.Fatal(err)
			}
			var lock *os.File
			bad := []byte(`{"schema_version":1,"actions":[{`)
			switch kind {
			case "locked":
				lock, err = os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
				if err != nil {
					t.Fatal(err)
				}
				defer lock.Close()
				if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
					t.Fatal(err)
				}
			case "corrupt":
				if err = os.WriteFile(path, bad, 0600); err != nil {
					t.Fatal(err)
				}
			case "public-root":
				if err = os.Chmod(c.cfg.Root, 0755); err != nil {
					t.Fatal(err)
				}
				defer os.Chmod(c.cfg.Root, 0700)
			}
			err = c.ProjectOperatorCancellationActions(ctx)
			var fileErr *OperatorActionFileError
			if !errors.As(err, &fileErr) || fileErr.Unwrap() == nil || strings.Contains(fileErr.Error(), c.cfg.Root) {
				t.Fatal("file failure was not isolated/redacted with its original cause")
			}
			if kind == "corrupt" {
				body, e := os.ReadFile(path)
				if e != nil || !bytes.Equal(body, bad) {
					t.Fatal("corrupt file was replaced")
				}
			}
			if kind == "public-root" {
				info, e := os.Stat(c.cfg.Root)
				if e != nil || info.Mode().Perm() != 0755 {
					t.Fatal("projection repaired root permissions")
				}
				if _, e = os.Stat(path + ".lock"); !os.IsNotExist(e) {
					t.Fatal("invalid root created a lock")
				}
			}
			after, e := c.ManagedSession(ctx, original.ID)
			if e != nil || !bytes.Equal(encoded(original), encoded(after)) {
				t.Fatal("failed file projection changed held execution authority", e)
			}
			// Only this test's owned local fixture is repaired; durable demand is unchanged.
			switch kind {
			case "locked":
				if e = unix.Flock(int(lock.Fd()), unix.LOCK_UN); e != nil {
					t.Fatal(e)
				}
			case "corrupt":
				if e = os.Remove(path); e != nil {
					t.Fatal(e)
				}
			case "public-root":
				if e = os.Chmod(c.cfg.Root, 0700); e != nil {
					t.Fatal(e)
				}
			}
			if e = c.ProjectOperatorCancellationActions(ctx); e != nil {
				t.Fatal("durable projection did not retry after local repair", e)
			}
			if len(operatorReadActions(t, path).Actions) != 1 {
				t.Fatal("retry lost the pending cancellation")
			}
		})
	}
}

type operatorLogSignal chan struct{}

func (s operatorLogSignal) Write(body []byte) (int, error) {
	if bytes.Contains(body, []byte("operator-action file unavailable")) {
		select {
		case s <- struct{}{}:
		default:
		}
	}
	return len(body), nil
}
func TestOperatorCancellationLoopRetriesFileFailureAndJoins(t *testing.T) {
	f := operatorCPU(t, "running", 2)
	c := f.f.c
	path, err := c.OperatorActionsPath()
	if err != nil {
		t.Fatal(err)
	}
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	signal := make(operatorLogSignal, 1)
	old := log.Writer()
	log.SetOutput(signal)
	defer log.SetOutput(old)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	var loopErr error
	go func() { loopErr = c.RunOperatorActions(ctx, time.Millisecond); close(done) }()
	defer func() {
		cancel()
		select {
		case <-done:
			if !platform.IsPureCancellation(loopErr) {
				t.Error("projection loop did not cancel cleanly", loopErr)
			}
		case <-time.After(5 * time.Second):
			t.Error("projection loop did not join")
		}
	}()
	select {
	case <-signal:
	case <-done:
		t.Fatal("file failure stopped joined loop", loopErr)
	case <-time.After(5 * time.Second):
		t.Fatal("projection loop did not report pending file failure")
	}
	if err = unix.Flock(int(lock.Fd()), unix.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if _, err = os.Stat(path); err == nil {
			break
		}
		if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		select {
		case <-done:
			t.Fatal("projection loop stopped after file repair", loopErr)
		case <-deadline.C:
			t.Fatal("automatic projection did not retry repaired local file")
		case <-tick.C:
		}
	}
	if len(operatorReadActions(t, path).Actions) != 1 {
		t.Fatal("automatic retry lost exact cancellation")
	}
}
func TestOperatorCancellationDatabaseFailureIsNotFileProjectionError(t *testing.T) {
	f := operatorCPU(t, "running", 2)
	if err := f.f.c.db.Close(); err != nil {
		t.Fatal(err)
	}
	err := f.f.c.ProjectOperatorCancellationActions(context.Background())
	var fileErr *OperatorActionFileError
	if err == nil || errors.As(err, &fileErr) {
		t.Fatal("database failure was treated as recoverable file projection")
	}
	if err = f.f.c.RunOperatorActions(context.Background(), time.Millisecond); err == nil || errors.As(err, &fileErr) {
		t.Fatal("joined loop swallowed independent database failure")
	}
}
