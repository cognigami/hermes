package agent

import (
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The real leaf runs on the test host. Only its environment qualification is
// explicitly synthetic; production RunFinite still refuses Darwin as Linux.
func omittedExecutionFixture(t *testing.T, mode string) (*runner, *finiteOutput, *os.Root) {
	t.Helper()
	r, out, source := lateWaitFiniteFixture(t, mode)
	qualified, _ := kaggleAgentFixture(t)
	profile := qualified.KaggleCPUProfile
	profile.MaxSessionSeconds = 0
	r.admission.kaggleCPU = profile
	a := r.j.Work.Assignment
	a.StopNewUnitsAt, a.TerminateAt, a.HandoffDeadline = time.Time{}, time.Time{}, time.Time{}
	// No execution deadline exists for a wall-clock rollback to invalidate.
	r.j.ReceiptWall, r.lastWall = time.Now().Add(48*time.Hour), time.Now().Add(72*time.Hour)
	r.finiteRuntime.Reference.GOOS = "linux"
	out.envelope.Bundle.KaggleCPU = &contracts.KaggleCPUSession{Profile: *profile, OwnerID: "fixed-omission-owner", IssuedAt: time.Now().Add(24 * time.Hour)}
	out.envelope.Bundle.RuntimeRefs = []contracts.FiniteRuntimeRef{r.finiteRuntime.Reference}
	payload := []byte("original immutable input fetched after admission queue delay")
	input := contracts.Artifact{Digest: contracts.Hash(payload), Size: int64(len(payload)), MediaType: "application/octet-stream"}
	r.j.Work.Units[0].Inputs = []contracts.Artifact{input}
	out.envelope.Bundle.Blobs = []contracts.Artifact{r.finiteRuntime.Reference.Executable, input}
	out.envelope.Bundle.Members[0].Work = r.j.Work
	out.envelope.Bundle.Members[0].AssignmentDigest, _ = contracts.Digest(*a)
	out.envelope.BundleDigest, _ = contracts.Digest(out.envelope.Bundle)
	r.j.Finite.BundleDigest = out.envelope.BundleDigest
	binding, err := kaggleFixedBinding(out.envelope, nil)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(r.admission.root, "kaggle-cpu-session.json")
	if err = durable(path, binding); err != nil {
		t.Fatal(err)
	}
	if err = r.spool.TrackFile(a.AssignmentID, path); err != nil {
		t.Fatal(err)
	}
	if err = source.Mkdir("blobs", 0700); err != nil {
		t.Fatal(err)
	}
	if err = source.WriteFile("blobs/"+input.Digest, payload, 0600); err != nil {
		t.Fatal(err)
	}
	if err = r.admission.register(r.j); err != nil {
		t.Fatal(err)
	}
	if err = r.save(); err != nil {
		t.Fatal(err)
	}
	r.testFiniteEnvironment = func(ctx context.Context) error { return ctx.Err() }
	if omitted, err := r.executionClocksOmitted(); err != nil || !omitted {
		t.Fatal("synthetic fixture lacks exact fixed execution authority", omitted, err)
	}
	return r, out, source
}

func waitForOwnedFixtureFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("real child did not reach preparation barrier")
		case <-tick.C:
		}
	}
}

func TestOmittedExecutionClocksSurviveQueueFetchAndRealPreparation(t *testing.T) {
	r, out, source := omittedExecutionFixture(t, "clean")
	queued := make(chan struct{})
	var once sync.Once
	r.testFiniteEnvironment = func(ctx context.Context) error { once.Do(func() { close(queued) }); return ctx.Err() }
	// Another supplied synthetic reservation temporarily consumes admission.
	other := r.admission.entries[r.j.Work.Assignment.AssignmentID]
	other.allocation.Resources.CPUMilli = 3000
	r.admission.entries["queued-other"] = other
	gate := filepath.Join(r.cfg.Root, "preparation-release")
	r.testEnvironment = append(r.testEnvironment, "HERMES_TEST_CLOCK_OMISSION_GATE="+gate)
	var starts, waits atomic.Int64
	r.testSignal = func(p *os.Process, signal os.Signal) error { starts.Add(1); return p.Signal(signal) }
	r.testWait = func(cmd *exec.Cmd) error { waits.Add(1); return cmd.Wait() }
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.runFinite(ctx, source, out) }()
	waitBarrier(t, queued)
	select {
	case err := <-done:
		t.Fatal("omitted assignment expired while waiting for existing admission", err)
	case <-time.After(150 * time.Millisecond):
	}
	r.mu.Lock()
	started := r.j.ProcessStarted
	r.mu.Unlock()
	if started {
		t.Fatal("reservation queue was bypassed")
	}
	r.admission.remove("queued-other")
	waitForOwnedFixtureFile(t, gate+".entered")
	select {
	case err := <-done:
		t.Fatal("omitted clocks killed a preparing real child", err)
	case <-time.After(150 * time.Millisecond):
	}
	if err := os.WriteFile(gate, []byte("release preparation"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || !r.j.Quiescent || r.j.Uncertain || !r.terminalPersisted || len(r.j.Started) != 3 || len(r.j.Candidates) != 3 || starts.Load() != 0 || waits.Load() != 1 {
		t.Fatal("omission changed successful protocol/inventory/owned wait", err, r.j, starts.Load(), waits.Load())
	}
	input := r.j.Work.Units[0].Inputs[0]
	if data, err := os.ReadFile(filepath.Join(r.cfg.Root, "work", "inputs", input.Digest)); err != nil || contracts.Hash(data) != input.Digest {
		t.Fatal("omission lost normal input fetch/staging", err)
	}
	if _, err := out.fs.Stat("finals/" + out.envelope.Bundle.Members[0].AssignmentDigest + ".json"); err != nil {
		t.Fatal("no-handoff mode failed ordinary final publication", err)
	}
}

func TestOmittedExecutionFailureStillJoinsOneOwnedWait(t *testing.T) {
	r, out, source := omittedExecutionFixture(t, "unit")
	release, observed := make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	r.testWait = func(cmd *exec.Cmd) error {
		err := cmd.Wait()
		close(observed)
		<-release
		return err
	}
	done := make(chan error, 1)
	go func() { done <- r.runFinite(context.Background(), source, out) }()
	waitBarrier(t, observed)
	select {
	case err := <-done:
		t.Fatal("zero handoff discarded the owned Wait", err)
	case <-time.After(150 * time.Millisecond):
	}
	once.Do(func() { close(release) })
	if err := <-done; err == nil || !r.j.Quiescent || r.j.Uncertain || !r.terminalPersisted || len(r.j.Candidates) != 1 || len(r.j.Started) != 2 {
		t.Fatal("failure invented success or lost joined prefix", err, r.j)
	}
}

func TestOmittedNonarrivingWaitStopsOnlyAtCallerCancellation(t *testing.T) {
	r, out, source := omittedExecutionFixture(t, "unit")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	release, entered, reaped := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }); waitBarrier(t, reaped) })
	r.testWait = func(cmd *exec.Cmd) error {
		close(entered)
		<-release
		err := cmd.Wait()
		close(reaped)
		return err
	}
	done := make(chan error, 1)
	go func() { done <- r.runFinite(ctx, source, out) }()
	waitBarrier(t, entered)
	select {
	case err := <-done:
		t.Fatal("omitted handoff created a hidden observation timeout", err)
	case <-time.After(150 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("explicit cancellation cause lost", err)
		}
	case <-time.After(time.Second):
		t.Fatal("owned observation ignored caller cancellation")
	}
	if !r.j.Uncertain || r.j.Quiescent || !r.j.GateClosed || r.terminalPersisted || len(r.j.Candidates) != 1 || r.admission.entries[r.j.Work.Assignment.AssignmentID].quiescent {
		t.Fatal("cancellation manufactured exit or released uncertain work", r.j)
	}
	inventory := r.finiteInventory()
	if inventory.Final != nil || !inventory.Uncertain {
		t.Fatal("missing owned Wait became a finite final")
	}
	once.Do(func() { close(release) })
	waitBarrier(t, reaped)
	if !r.j.Uncertain || r.j.Quiescent {
		t.Fatal("late unowned delivery patched uncertainty")
	}
}

func TestOmissionPermissionIsRecheckedBeforeStartsAndGrants(t *testing.T) {
	for _, mode := range []string{"connected", "finite-prefix", "journal", "profile", "runtime", "work", "fixed-binding"} {
		t.Run(mode, func(t *testing.T) {
			r, _, _ := omittedExecutionFixture(t, "clean")
			switch mode {
			case "connected":
				r.cfg.Client = &controllerclient.Client{}
			case "finite-prefix":
				r.j.Finite = nil
			case "journal":
				r.j.Finite.BundleDigest = contracts.Hash([]byte("different bundle"))
			case "profile":
				profile := *r.admission.kaggleCPU
				profile.Revision++
				r.admission.kaggleCPU = &profile
			case "runtime":
				r.finiteRuntime.Reference.ISABaseline = "wrong"
			case "work":
				r.j.Work.Units = append([]contracts.Unit(nil), r.j.Work.Units...)
				r.j.Work.Units[0].Operation = "different-operation"
			case "fixed-binding":
				if err := durable(filepath.Join(r.admission.root, "kaggle-cpu-session.json"), kaggleFixedSession{}); err != nil {
					t.Fatal(err)
				}
			}
			if ctx, cancel, err := r.executionContext(context.Background()); err == nil {
				cancel()
				t.Fatal("unqualified omitted start received execution context", ctx)
			}
			control := contracts.AssignmentControl{SchemaVersion: 1, AssignmentID: r.j.Work.Assignment.AssignmentID, Revision: 1, Action: "drain", TerminateAt: time.Now().Add(time.Second)}
			if _, err := r.applyControl(control); err == nil || r.j.Control.Revision != 0 {
				t.Fatal("unqualified omission admitted an explicit control", err)
			}
			if err := r.execute(context.Background()); err == nil || r.j.ProcessStarted {
				t.Fatal("unqualified omitted execution reached child start", err)
			}
			if _, err := os.Stat(filepath.Join(r.cfg.Root, "work", "manifest.json")); !os.IsNotExist(err) {
				t.Fatal("contextual proof followed rather than preceded the application manifest", err)
			}
			if allowed, err := r.grant("first"); err == nil || allowed || len(r.j.Started) != 0 {
				t.Fatal("unqualified omitted grant escaped contextual proof", allowed, err)
			}
		})
	}
}

func TestConnectedOmissionIncomingAndReceiveCrashPrefixesNeverStart(t *testing.T) {
	for _, phase := range []string{"incoming", "intent", "journal", "active"} {
		t.Run(phase, func(t *testing.T) {
			cfg := hostTestConfig(t.TempDir())
			cfg.HostID = "host"
			binary, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			cfg.RuntimeArgv = []string{binary}
			work := receiveCrashWork()
			work.Assignment.StopNewUnitsAt, work.Assignment.TerminateAt, work.Assignment.HandoffDeadline = time.Time{}, time.Time{}, time.Time{}
			if phase != "incoming" {
				h, err := openHost(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = h.pollRequest(); err != nil {
					t.Fatal(err)
				}
				crash := errors.New("synthetic crash at receive boundary")
				h.testReceiveBoundary = func(at string) error {
					if at == phase {
						return crash
					}
					return nil
				}
				if _, err = h.receive(work); err != crash {
					t.Fatal("did not retain the exact clean omitted receive prefix", err)
				}
				if err = h.Close(); err != nil {
					t.Fatal(err)
				}
			}
			var unexpected, requests atomic.Int64
			cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
				requests.Add(1)
				switch req.URL.Path {
				case "/v1/register":
					return shutdownResponse(admissionBudget())
				case "/v1/poll":
					return shutdownResponse(work)
				default:
					unexpected.Add(1)
					return nil, errors.New("omitted connected work reached execution/reconciliation")
				}
			})}}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err = Run(ctx, cfg); err == nil || !strings.Contains(err.Error(), "clock") || unexpected.Load() != 0 {
				t.Fatal("connected mode admitted an omitted or Finite=nil recovered prefix", err, unexpected.Load())
			}
			if (phase == "journal" || phase == "active") && requests.Load() != 0 {
				t.Fatal("recovered clock-omitted prefix entered connected I/O", requests.Load())
			}
			h, err := openHost(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			for _, r := range h.active {
				if r.j.Finite != nil || r.j.ProcessStarted || len(r.j.Started) != 0 || r.j.Quiescent || r.j.FinalSent {
					t.Fatal("connected rejection changed clean receive proof", r.j)
				}
			}
		})
	}
}

func TestOmittedCallerCancellationInterruptsRealPreparation(t *testing.T) {
	r, out, source := omittedExecutionFixture(t, "clean")
	gate := filepath.Join(r.cfg.Root, "preparation-release")
	r.testEnvironment = append(r.testEnvironment, "HERMES_TEST_CLOCK_OMISSION_GATE="+gate)
	exited := make(chan *exec.Cmd, 1)
	var signals atomic.Int64
	r.testSignal = func(p *os.Process, signal os.Signal) error { signals.Add(1); return p.Signal(signal) }
	r.testWait = func(cmd *exec.Cmd) error { err := cmd.Wait(); exited <- cmd; return err }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.runFinite(ctx, source, out) }()
	waitForOwnedFixtureFile(t, gate+".entered")
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal("explicit caller cancellation disappeared", err)
		}
	case <-time.After(time.Second):
		t.Fatal("omission suppressed caller interruption")
	}
	select {
	case cmd := <-exited:
		if cmd.ProcessState == nil {
			t.Fatal("cancellation fixture lacked real owned exit")
		}
	case <-time.After(time.Second):
		t.Fatal("canceled synthetic leaf was not reaped")
	}
	if signals.Load() != 1 || len(r.j.Started) != 0 || len(r.j.Candidates) != 0 || !r.j.GateClosed {
		t.Fatal("caller cancellation repeated stop or fabricated progress", signals.Load(), r.j)
	}
	// A ready owned Wait can win cancellation; a later result cannot patch
	// uncertainty. Both honest outcomes preserve the caller's cancellation.
	if r.j.Quiescent {
		if r.j.Uncertain || !r.terminalPersisted {
			t.Fatal("contradictory positive exit evidence", r.j)
		}
	} else if !r.j.Uncertain || r.terminalPersisted || r.finiteInventory().Final != nil {
		t.Fatal("cancellation without received proof manufactured a final", r.j)
	}
}

func TestQualifiedOmissionHonorsExplicitDrainCutoff(t *testing.T) {
	r, out, source := omittedExecutionFixture(t, "clean")
	gate := filepath.Join(r.cfg.Root, "preparation-release")
	r.testEnvironment = append(r.testEnvironment, "HERMES_TEST_CLOCK_OMISSION_GATE="+gate)
	var signals, waits atomic.Int64
	r.testSignal = func(p *os.Process, signal os.Signal) error { signals.Add(1); return p.Signal(signal) }
	r.testWait = func(cmd *exec.Cmd) error { waits.Add(1); return cmd.Wait() }
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.runFinite(ctx, source, out) }()
	waitForOwnedFixtureFile(t, gate+".entered")
	cutoff := time.Now().Add(300 * time.Millisecond)
	control := contracts.AssignmentControl{SchemaVersion: 1, AssignmentID: r.j.Work.Assignment.AssignmentID, Revision: 1, Action: "drain", TerminateAt: cutoff}
	if ack, err := r.applyControl(control); err != nil || ack.Revision != 1 || ack.LastGrantIndex != 0 {
		t.Fatal("omission manufactured a year-one control upper bound", ack, err)
	}
	if granted, err := r.grant("first"); err != nil || granted {
		t.Fatal("explicit drain did not close future grants", granted, err)
	}
	select {
	case err := <-done:
		t.Fatal("explicit future cutoff became an immediate stop", err)
	case <-time.After(100 * time.Millisecond):
	}
	select {
	case err := <-done:
		if err == nil || time.Now().Before(cutoff) || !r.j.Quiescent || r.j.Uncertain || !r.terminalPersisted || signals.Load() != 1 || waits.Load() != 1 || len(r.j.Started) != 0 {
			t.Fatal("requested drain lost its cutoff, exit proof or remainder", err, r.j, signals.Load(), waits.Load())
		}
	case <-time.After(time.Second):
		t.Fatal("omission ignored the explicitly requested drain cutoff")
	}
}

func TestOmittedFixedKaggleStillCannotExecuteDarwinAsLinux(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("native Darwin negative qualification")
	}
	cfg, envelope := kaggleAgentFixture(t)
	cfg.KaggleCPUProfile.MaxSessionSeconds = 0
	envelope.Bundle.KaggleCPU.Profile.MaxSessionSeconds = 0
	envelope.Bundle.KaggleCPU.IssuedAt = time.Now().Add(24 * time.Hour)
	a := envelope.Bundle.Members[0].Work.Assignment
	a.StopNewUnitsAt, a.TerminateAt, a.HandoffDeadline = time.Time{}, time.Time{}, time.Time{}
	envelope.Bundle.Members[0].AssignmentDigest, _ = contracts.Digest(*a)
	envelope.BundleDigest, _ = contracts.Digest(envelope.Bundle)
	if err := RunFinite(context.Background(), cfg, envelope); err == nil || !strings.Contains(err.Error(), "explicit Linux target") {
		t.Fatal("omission replaced Linux qualification with Darwin or issuance-clock rejection", err)
	}
	if _, err := os.Stat(filepath.Join(cfg.Config.Root, "identity.json")); !os.IsNotExist(err) {
		t.Fatal("target rejection mutated the execution root", err)
	}
}

func TestNativeFiniteOmissionStillRejectsWithoutQualifiedKaggle(t *testing.T) {
	cfg, envelope := finiteAgentFixture(t, 1)
	a := envelope.Bundle.Members[0].Work.Assignment
	a.StopNewUnitsAt, a.TerminateAt, a.HandoffDeadline = time.Time{}, time.Time{}, time.Time{}
	envelope.Bundle.Members[0].AssignmentDigest, _ = contracts.Digest(*a)
	envelope.BundleDigest, _ = contracts.Digest(envelope.Bundle)
	if err := RunFinite(context.Background(), cfg, envelope); err == nil {
		t.Fatal("native finite omission acquired unbounded execution")
	}
	if _, err := os.Stat(filepath.Join(cfg.Config.Root, "identity.json")); !os.IsNotExist(err) {
		t.Fatal("invalid omission mutated the native execution root", err)
	}
	// Structural inspection/JSON can retain the absence without granting starts.
	body, err := json.Marshal(*a)
	if err != nil || strings.Contains(string(body), "terminate_at") {
		t.Fatal("omitted clocks were serialized as zero/sentinels", err)
	}
}
