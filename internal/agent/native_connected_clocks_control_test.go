package agent

import (
	"context"
	"errors"
	"hermes/internal/contracts"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestNativeConnectedOmissionHonorsExplicitDrain(t *testing.T) {
	_, r, _ := nativeConnectedClockFixture(t, "clean")
	gate := filepath.Join(r.cfg.Root, "native-drain-release")
	r.cfg.RuntimeArgv = append(r.cfg.RuntimeArgv, "--native-clock-gate="+gate)
	var signals, waits atomic.Int64
	r.testSignal = func(p *os.Process, s os.Signal) error { signals.Add(1); return p.Signal(s) }
	r.testWait = func(cmd *exec.Cmd) error { waits.Add(1); return cmd.Wait() }
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.assignment(ctx) }()
	waitForOwnedFixtureFile(t, gate+".entered")
	cutoff := time.Now().Add(300 * time.Millisecond)
	control := contracts.AssignmentControl{SchemaVersion: 1, AssignmentID: r.j.Work.Assignment.AssignmentID, Revision: 1, Action: "drain", TerminateAt: cutoff}
	if ack, err := r.applyControl(control); err != nil || ack.LastGrantIndex != 0 {
		t.Fatal(ack, err)
	}
	if allowed, err := r.grant("first"); err != nil || allowed {
		t.Fatal("explicit drain allowed a new grant", allowed, err)
	}
	select {
	case err := <-done:
		t.Fatal("explicit cutoff became immediate year-one termination", err)
	case <-time.After(100 * time.Millisecond):
	}
	select {
	case err := <-done:
		if err != nil || time.Now().Before(cutoff) || !r.j.Quiescent || r.j.Uncertain || !r.j.FinalSent || signals.Load() != 1 || waits.Load() != 1 || len(r.j.Started) != 0 {
			t.Fatal("explicit native drain lost cutoff/proof", err, r.j, signals.Load(), waits.Load())
		}
	case <-time.After(time.Second):
		t.Fatal("native omission ignored explicit drain")
	}
}

func TestNativeConnectedOmissionCallerCancellationStopsRealPreparation(t *testing.T) {
	_, r, _ := nativeConnectedClockFixture(t, "clean")
	gate := filepath.Join(r.cfg.Root, "native-cancel-release")
	r.cfg.RuntimeArgv = append(r.cfg.RuntimeArgv, "--native-clock-gate="+gate)
	var signals atomic.Int64
	reaped := make(chan struct{})
	r.testSignal = func(p *os.Process, s os.Signal) error { signals.Add(1); return p.Signal(s) }
	r.testWait = func(cmd *exec.Cmd) error { err := cmd.Wait(); close(reaped); return err }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.assignment(ctx) }()
	waitForOwnedFixtureFile(t, gate+".entered")
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("native preparation ignored caller cancellation")
	}
	waitBarrier(t, reaped)
	if signals.Load() != 1 || len(r.j.Started) != 0 || len(r.j.Candidates) != 0 || !r.j.GateClosed || r.j.FinalSent {
		t.Fatal("cancellation fabricated execution/final", r.j, signals.Load())
	}
	if r.j.Quiescent {
		if r.j.Uncertain || !r.terminalPersisted {
			t.Fatal(r.j)
		}
	} else if !r.j.Uncertain || r.terminalPersisted {
		t.Fatal("missing Wait became exit proof", r.j)
	}
}

func TestNativeConnectedOmissionResourceStopPreservesTypedEvidence(t *testing.T) {
	_, r, p := nativeConnectedClockFixture(t, "clean")
	r.cfg.SyntheticBackend = true
	r.cfg.SyntheticPhase = "unit"
	r.cfg.SyntheticMemoryBytes = 128 << 20
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := r.assignment(ctx); err != nil {
		t.Fatal(err)
	}
	if !r.j.Quiescent || r.j.Uncertain || !r.j.FinalSent || r.j.ResourceStop == nil || !r.j.ResourceStopAcknowledged || r.j.ResourceStop.Source != "synthetic_test_event" || len(r.j.Started) != 1 || len(r.j.Candidates) != 0 {
		t.Fatal("omission weakened typed resource cleanup", r.j)
	}
	if len(p.finals) != 1 || len(p.finals[0].Interrupted) != 1 || len(p.finals[0].NeverStarted) != 2 {
		t.Fatal("resource stop changed original grant partition", p.finals)
	}
}

func TestNativeConnectedOmissionHeldAndLateWaitKeepOriginalOwnership(t *testing.T) {
	for _, cancelFirst := range []bool{false, true} {
		name := "held-positive-wait"
		if cancelFirst {
			name = "caller-cancel-before-late-wait"
		}
		t.Run(name, func(t *testing.T) {
			_, r, p := nativeConnectedClockFixture(t, "unit")
			entered, release, reaped := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var once sync.Once
			t.Cleanup(func() { once.Do(func() { close(release) }); waitBarrier(t, reaped) })
			var waits atomic.Int64
			r.testWait = func(cmd *exec.Cmd) error {
				waits.Add(1)
				close(entered)
				<-release
				err := cmd.Wait()
				close(reaped)
				return err
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- r.assignment(ctx) }()
			waitBarrier(t, entered)
			select {
			case err := <-done:
				t.Fatal("omitted handoff invented an observation timeout", err)
			case <-time.After(150 * time.Millisecond):
			}
			if cancelFirst {
				cancel()
				select {
				case err := <-done:
					if !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
				case <-time.After(time.Second):
					t.Fatal("held Wait ignored explicit caller cancellation")
				}
				if !r.j.Uncertain || r.j.Quiescent || r.j.FinalSent || r.terminalPersisted || len(p.finals) != 0 {
					t.Fatal("missing Wait manufactured FINAL", r.j)
				}
				entry := r.admission.entries[r.j.Work.Assignment.AssignmentID]
				if entry.quiescent {
					t.Fatal("missing Wait released native allocation")
				}
				before := r.j.NativeClockAssignmentDigest
				once.Do(func() { close(release) })
				waitBarrier(t, reaped)
				if !r.j.Uncertain || r.j.Quiescent || r.j.NativeClockAssignmentDigest != before {
					t.Fatal("late Wait patched uncertainty or original binding", r.j)
				}
			} else {
				once.Do(func() { close(release) })
				if err := <-done; err == nil || !completedAssignment(err) || !r.j.Quiescent || r.j.Uncertain || !r.j.FinalSent || len(r.j.Candidates) != 1 || len(r.j.Started) != 2 {
					t.Fatal("held positive Wait lost prefix/final", err, r.j)
				}
			}
			if waits.Load() != 1 {
				t.Fatal("more than one owned Wait", waits.Load())
			}
		})
	}
}
