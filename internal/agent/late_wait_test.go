package agent

import (
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/platform"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// A real owned leaf exercises each protocol boundary without descendants.
func TestLateWaitLeafHelper(t *testing.T) {
	mode := os.Getenv("HERMES_TEST_LATE_WAIT")
	if mode == "" {
		return
	}
	var manifest, output string
	for i, arg := range os.Args {
		if i+1 < len(os.Args) {
			if arg == "--manifest" {
				manifest = os.Args[i+1]
			}
			if arg == "--output" {
				output = os.Args[i+1]
			}
		}
	}
	body, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var local struct {
		Assignment contracts.Assignment `json:"assignment"`
	}
	if err = json.Unmarshal(body, &local); err != nil {
		t.Fatal(err)
	}
	if gate := os.Getenv("HERMES_TEST_CLOCK_OMISSION_GATE"); gate != "" {
		var raw map[string]json.RawMessage
		if err = json.Unmarshal(body, &raw); err != nil || len(raw) != 3 || raw["schema_version"] == nil || raw["assignment"] == nil || raw["units"] == nil {
			t.Fatal("clock omission changed the application manifest envelope", err)
		}
		var assignment map[string]json.RawMessage
		if err = json.Unmarshal(raw["assignment"], &assignment); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"stop_new_units_at", "terminate_at", "handoff_deadline"} {
			if _, present := assignment[key]; present {
				t.Fatal("omission became a zero/sentinel clock", key)
			}
		}
		if err = os.WriteFile(gate+".entered", []byte("real child preparing"), 0600); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			if _, err = os.Stat(gate); err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("fixture preparation barrier was not released")
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	send := func(kind, unit, path string) {
		if err := contracts.WriteMessage(os.Stdout, contracts.Message{SchemaVersion: 1, Type: kind, UnitID: unit, ManifestPath: path}); err != nil {
			t.Fatal(err)
		}
	}
	if mode == "readiness" {
		send("not-ready", "", "")
		time.Sleep(time.Minute)
		return
	}
	send("ready", "", "")
	reader := contracts.MessageReader(os.Stdin)
	for index, unit := range local.Assignment.Units {
		message, err := contracts.ReadMessage(reader)
		if err != nil || message.Type != "execute_unit" || message.UnitID != unit.UnitID {
			t.Fatal("missing exact grant", message, err)
		}
		if mode == "unit" && index == 1 {
			send("not-a-result", unit.UnitID, "")
			time.Sleep(time.Minute)
			return
		}
		payload := []byte("retained synthetic prefix " + unit.UnitID)
		path := unit.UnitID + ".bin"
		if err = os.WriteFile(filepath.Join(output, path), payload, 0600); err != nil {
			t.Fatal(err)
		}
		candidate := contracts.Candidate{SchemaVersion: 1, UnitID: unit.UnitID, SpecDigest: unit.SpecDigest, AssignmentID: local.Assignment.AssignmentID, AttemptID: local.Assignment.AssignmentID, Outcome: "ok", Files: []contracts.ResultFile{{Path: path, Artifact: contracts.Artifact{Digest: contracts.Hash(payload), Size: int64(len(payload)), MediaType: "application/octet-stream"}}}}
		body, _ := json.Marshal(candidate)
		if err = os.WriteFile(filepath.Join(output, "candidate.json"), body, 0600); err != nil {
			t.Fatal(err)
		}
		send("unit_result", unit.UnitID, "candidate.json")
		message, err = contracts.ReadMessage(reader)
		if err != nil || message.Type != "published" || message.UnitID != unit.UnitID {
			t.Fatal("missing durable publication ACK", message, err)
		}
	}
	message, err := contracts.ReadMessage(reader)
	if err != nil || message.Type != "finish" {
		t.Fatal("missing finish", message, err)
	}
	send("finished", "", "")
	if mode == "clean" {
		return
	}
	// finished is not exit proof: remain live through enforced termination.
	time.Sleep(time.Minute)
}

func lateWaitFiniteFixture(t *testing.T, mode string) (*runner, *finiteOutput, *os.Root) {
	t.Helper()
	_, r, out := finiteOutputFixture(t)
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(binary)
	if err != nil {
		t.Fatal(err)
	}
	build := platform.Current()
	r.finiteRuntime = &FiniteRuntimeBinding{Reference: contracts.FiniteRuntimeRef{Runtime: r.j.Work.Assignment.Runtime, GOOS: build.GOOS, GOARCH: build.GOARCH, ISABaseline: build.ISABaseline, Executable: contracts.Artifact{Digest: contracts.Hash(data), Size: int64(len(data)), MediaType: "application/octet-stream"}}}
	r.cfg.RuntimeArgv = []string{binary, "-test.run=^TestLateWaitLeafHelper$", "--"}
	r.testEnvironment = []string{"HERMES_TEST_LATE_WAIT=" + mode}
	unit := r.j.Work.Units[0]
	r.j.Work.Units = nil
	r.j.Work.Package.Units = nil
	for _, id := range []string{"first", "second", "third"} {
		u := unit
		u.UnitID, u.SpecDigest = id, contracts.Hash([]byte(id))
		r.j.Work.Units = append(r.j.Work.Units, u)
		r.j.Work.Package.Units = append(r.j.Work.Package.Units, contracts.UnitRef{UnitID: id, SpecDigest: u.SpecDigest})
	}
	a := r.j.Work.Assignment
	a.Units = r.j.Work.Package.Units
	a.PackageDigest, _ = contracts.Digest(*r.j.Work.Package)
	now := time.Now()
	a.StopNewUnitsAt, a.TerminateAt, a.HandoffDeadline = now.Add(time.Second), now.Add(2*time.Second), now.Add(4*time.Second)
	r.received, r.j.ReceiptWall = now, now.UTC()
	r.j.Quiescent = false
	out.envelope.Bundle.Members[0].Work = r.j.Work
	out.envelope.Bundle.Members[0].AssignmentDigest, _ = contracts.Digest(*a)
	out.envelope.Bundle.RuntimeRefs = []contracts.FiniteRuntimeRef{r.finiteRuntime.Reference}
	out.envelope.Bundle.Blobs = []contracts.Artifact{r.finiteRuntime.Reference.Executable}
	out.envelope.BundleDigest, _ = contracts.Digest(out.envelope.Bundle)
	r.j.Finite.BundleDigest = out.envelope.BundleDigest
	r.finiteOutput = out
	if err = r.admission.register(r.j); err != nil {
		t.Fatal(err)
	}
	if err = r.save(); err != nil {
		t.Fatal(err)
	}
	if err = out.bundle(r); err != nil {
		t.Fatal(err)
	}
	source, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { source.Close() })
	return r, out, source
}

func waitBarrier(t *testing.T, barrier <-chan struct{}) {
	t.Helper()
	select {
	case <-barrier:
	case <-time.After(5 * time.Second):
		t.Fatal("owned lifecycle did not reach fixture barrier")
	}
}

func TestLateOwnedWaitFinalizesBeforeFirstUncertainty(t *testing.T) {
	for _, mode := range []string{"readiness", "unit", "finished"} {
		t.Run(mode, func(t *testing.T) {
			r, out, source := lateWaitFiniteFixture(t, mode)
			release, observed, killed := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var releaseOnce, killOnce sync.Once
			t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
			var waits, signals atomic.Int64
			r.testSignal = func(p *os.Process, signal os.Signal) error {
				signals.Add(1)
				err := p.Signal(signal)
				if err == nil && signal == syscall.SIGKILL {
					killOnce.Do(func() { close(killed) })
				}
				return err
			}
			r.testWait = func(cmd *exec.Cmd) error {
				waits.Add(1)
				err := cmd.Wait()
				close(observed)
				<-release // Hold delivery of real owned proof, not a fake exit.
				return err
			}
			done := make(chan error, 1)
			go func() { done <- r.runFinite(context.Background(), source, out) }()
			waitBarrier(t, killed)
			waitBarrier(t, observed)
			// The barrier remains held beyond the removed100ms observation bound.
			select {
			case err := <-done:
				t.Fatal("execute abandoned its owned Wait", err)
			case <-time.After(250 * time.Millisecond):
			}
			r.mu.Lock()
			premature := r.j.Uncertain || r.j.Quiescent || !r.j.GateClosed
			r.mu.Unlock()
			if premature {
				t.Fatal("unobserved exit changed lifecycle")
			}
			if _, err := out.fs.Stat("finals/" + out.envelope.Bundle.Members[0].AssignmentDigest + ".json"); !os.IsNotExist(err) {
				t.Fatal("lifecycle published before owned Wait delivery", err)
			}
			releaseOnce.Do(func() { close(release) })
			if err := <-done; err == nil {
				t.Fatal("protocol/deadline/nonzero exit lost its cause")
			}
			if waits.Load() != 1 || signals.Load() != 1 || !r.j.Quiescent || r.j.Uncertain || !r.terminalPersisted || !r.j.GateClosed {
				t.Fatal("late proof was lost or Start/Wait/stop repeated", waits.Load(), signals.Load(), r.j)
			}
			data, err := out.fs.ReadFile("finals/" + out.envelope.Bundle.Members[0].AssignmentDigest + ".json")
			if err != nil {
				t.Fatal(err)
			}
			var inventory contracts.FiniteFinalInventory
			if err = json.Unmarshal(data, &inventory); err != nil || inventory.Final == nil || inventory.Uncertain || !inventory.Reconciliation.Quiescent {
				t.Fatal("first exported lifecycle lacks joined proof", err)
			}
			var completed, interrupted, never []string
			switch mode {
			case "readiness":
				never = []string{"first", "second", "third"}
			case "unit":
				completed, interrupted, never = []string{"first"}, []string{"second"}, []string{"third"}
			case "finished":
				completed = []string{"first", "second", "third"}
			}
			if !reflect.DeepEqual(inventory.Final.Completed, completed) || !reflect.DeepEqual(inventory.Final.Interrupted, interrupted) || !reflect.DeepEqual(inventory.Final.NeverStarted, never) || len(r.j.Started) != len(completed)+len(interrupted) {
				t.Fatal("inexact final/grant inventory", inventory.Final)
			}
			if !r.admission.entries[r.j.Work.Assignment.AssignmentID].quiescent {
				t.Fatal("positive proof did not release execution reservation")
			}
		})
	}
}

func TestOwnedWaitMissingAtHandoffRetainsUncertaintyAndPrefix(t *testing.T) {
	r, out, source := lateWaitFiniteFixture(t, "unit")
	// Keep these original bounds unchanged throughout the operation.
	a := r.j.Work.Assignment
	ctx, cancel := context.WithDeadline(context.Background(), a.HandoffDeadline)
	defer cancel()
	out.ctx = ctx // The real finite outer context expires at the whole handoff.
	release, entered, reaped := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }); waitBarrier(t, reaped) })
	r.testWait = func(cmd *exec.Cmd) error {
		close(entered)
		<-release // No Wait/ProcessState proof before the original handoff.
		err := cmd.Wait()
		close(reaped)
		return err
	}
	done := make(chan error, 1)
	go func() { done <- r.runFinite(ctx, source, out) }()
	waitBarrier(t, entered)
	select {
	case err := <-done:
		if err == nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("handoff cancellation cause lost", err)
		}
	case <-time.After(time.Until(a.HandoffDeadline) + time.Second):
		t.Fatal("handoff did not bound observation")
	}
	if !r.j.Uncertain || r.j.Quiescent || !r.j.GateClosed || r.terminalPersisted || len(r.j.Candidates) != 1 || len(r.j.Started) != 2 || r.admission.entries[a.AssignmentID].quiescent {
		t.Fatal("Kill without Wait invented exit/released rights/lost prefix", r.j)
	}
	var persisted journal
	data, err := os.ReadFile(filepath.Join(r.cfg.Root, "journal.json"))
	if err != nil || json.Unmarshal(data, &persisted) != nil || !persisted.Uncertain || persisted.Quiescent {
		t.Fatal("uncertainty not durable", err)
	}
	digest, _ := contracts.Digest(r.j.Candidates[0])
	if _, err = out.fs.Stat("candidates/" + digest + ".json"); err != nil {
		t.Fatal("published prefix lost at expiry", err)
	}
	if _, err = out.fs.Stat("finals/" + out.envelope.Bundle.Members[0].AssignmentDigest + ".json"); !os.IsNotExist(err) {
		t.Fatal("export after entire handoff expiry was assumed", err)
	}
	once.Do(func() { close(release) })
	waitBarrier(t, reaped)
	if !r.j.Uncertain || r.j.Quiescent {
		t.Fatal("unowned late delivery patched sticky uncertainty")
	}
}

func TestSuccessfulOwnedWaitCannotHideCallerCancellation(t *testing.T) {
	r, _, _ := lateWaitFiniteFixture(t, "clean")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.testWait = func(cmd *exec.Cmd) error {
		err := cmd.Wait()
		if err != nil {
			// Errorf preserves cleanup/delivery from this Wait goroutine.
			t.Errorf("clean-exit cancellation fixture did not observe a successful Wait: %v", err)
		}
		cancel() // Both positive exit and caller cancellation are now true.
		return err
	}
	err := r.execute(ctx)
	if !errors.Is(err, context.Canceled) || !r.j.Quiescent || r.j.Uncertain || !r.terminalPersisted {
		t.Fatal("positive exit hid original caller cancellation", err, r.j)
	}
}

func TestEarlierCallerCancellationBoundsOwnedWaitAndPreservesPrimary(t *testing.T) {
	r := resourceExecutionRunner(t)
	release, observed, delivered := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }); waitBarrier(t, delivered) })
	r.testWait = func(cmd *exec.Cmd) error {
		err := cmd.Wait()
		close(observed)
		<-release
		defer close(delivered)
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.execute(ctx) }()
	waitBarrier(t, observed)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || !errors.Is(err, errResourceStopped) {
			t.Fatal("caller cancellation hid original resource stop or vice versa", err)
		}
	case <-time.After(time.Second):
		t.Fatal("original handoff ignored earlier caller cancellation")
	}
	if !r.j.Uncertain || r.j.Quiescent || r.terminalPersisted {
		t.Fatal("unreceived Wait result supplied positive proof", r.j)
	}
}

func TestJoinLeafWaitReadyProofWinsExpiredBoundary(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for i := 0; i < 100; i++ {
		exit := make(chan error, 1)
		proof := errors.New("owned observed result")
		exit <- proof
		if err, observed := joinLeafWait(ctx, time.Now().Add(-time.Second), exit); !observed || err != proof {
			t.Fatal("boundary discarded ready Wait")
		}
	}
}

func TestOwnedWaitECHILDCannotSupplyProcessStateProof(t *testing.T) {
	r := resourceExecutionRunner(t)
	var owned *exec.Cmd
	r.testWait = func(cmd *exec.Cmd) error { owned = cmd; return syscall.ECHILD }
	err := r.execute(context.Background())
	if !errors.Is(err, syscall.ECHILD) || !r.j.Uncertain || r.j.Quiescent || r.terminalPersisted {
		t.Fatal("ECHILD invented owned exit", err, r.j)
	}
	if owned == nil || owned.ProcessState != nil {
		t.Fatal("fixture unexpectedly supplied exit proof")
	}
	// Reap the actual killed fixture only after asserting no proof was inferred.
	_ = owned.Wait()
}
