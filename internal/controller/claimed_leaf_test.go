package controller

import (
	"bytes"
	"context"
	"errors"
	"hermes/internal/contracts"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Hold the stdout copier until the sole metadata connection is occupied. The
// child is real, and its owner must carry the resulting Wait proof across the
// contention rather than time it out and permanently strand its reservation.
type claimedLeafGateWriter struct {
	entered chan struct{}
	release chan struct{}
}

func (w claimedLeafGateWriter) Write(p []byte) (int, error) {
	close(w.entered)
	<-w.release
	return len(p), nil
}

func TestClaimedLeafObservedExitSurvivesMetadataContention(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		name := "normal-exit"
		if canceled {
			name = "caller-canceled"
		}
		t.Run(name, func(t *testing.T) {
			c, cfg := ingressFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			claim, err := c.ReserveControllerChild(ctx, "validator", "contended-wait", contracts.ResourceVector{})
			if err != nil {
				t.Fatal(err)
			}
			relative := "validation-" + claim.id
			if err = claim.ReserveScratch(ctx, relative, 128); err != nil {
				t.Fatal(err)
			}
			if err = os.Mkdir(filepath.Join(cfg.Root, relative), 0700); err != nil {
				t.Fatal(err)
			}
			gate := claimedLeafGateWriter{make(chan struct{}), make(chan struct{})}
			cmd := exec.Command("/bin/echo", "owned exit")
			cmd.Stdout = gate
			done := make(chan error, 1)
			go func() { done <- runClaimedLeaf(ctx, claim, cmd) }()
			select {
			case <-gate.entered:
			case err := <-done:
				t.Fatal("child ended before output gate", err)
			case <-time.After(3 * time.Second):
				t.Fatal("child did not reach output gate")
			}
			connection, err := c.db.Conn(context.Background())
			if err != nil {
				close(gate.release)
				t.Fatal(err)
			}
			defer connection.Close()
			close(gate.release)
			if canceled {
				cancel()
				select {
				case err = <-done:
					if !errors.Is(err, context.Canceled) {
						t.Fatal("caller cancellation hidden", err)
					}
				case <-time.After(500 * time.Millisecond):
					t.Fatal("metadata contention blocked caller cancellation")
				}
			}
			// Cross the old one-second proof-persistence deadline, not an
			// application runtime allowance. Only this fixture holds the DB.
			<-time.After(1200 * time.Millisecond)
			if err = connection.Close(); err != nil {
				t.Fatal(err)
			}
			if !canceled {
				select {
				case err = <-done:
					if err != nil {
						t.Fatal("positive Wait lost to metadata contention", err)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("child invocation did not return")
				}
			}
			deadline := time.NewTimer(3 * time.Second)
			defer deadline.Stop()
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			for {
				var exited, scratch int
				if err = c.db.QueryRow("SELECT exited,(SELECT count(*) FROM controller_storage WHERE claim_id=?) FROM validator_claims WHERE id=?", claim.id, claim.id).Scan(&exited, &scratch); err != nil {
					t.Fatal(err)
				}
				if exited == 1 && scratch == 0 {
					break
				}
				select {
				case <-deadline.C:
					t.Fatal("owned Wait proof permanently lost", exited, scratch)
				case <-tick.C:
				}
			}
			if _, err = os.Stat(filepath.Join(cfg.Root, relative)); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("exited scratch not removed", err)
			}
		})
	}
}

func ScenarioClaimedLeafCopyErrorPreservesOperationalFailureButReleasesKnownExit(t *testing.T, constructors HTTPConstructors) {
	f := setup(t, constructors)
	f.stopValidation()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	claim, e := f.c.ReserveControllerChild(ctx, "validator", "bounded-copy", contracts.ResourceVector{})
	if e != nil {
		t.Fatal(e)
	}
	cmd := exec.Command("/bin/echo", "one small kernel pipe write")
	cmd.Stdout = &limitedBuffer{max: 1}
	e = runClaimedLeaf(ctx, claim, cmd)
	if e == nil {
		t.Fatal("output limit became success")
	}
	if cmd.ProcessState == nil || !cmd.ProcessState.Success() {
		t.Fatal("fixture lacks positive OS exit", cmd.ProcessState, e)
	}
	var exited int
	if err := f.c.db.QueryRow("SELECT exited FROM validator_claims WHERE id=?", claim.id).Scan(&exited); err != nil || exited != 1 {
		t.Fatal("copy error leaked known-exited reservation", exited, err)
	}
	var accepted int
	if err := f.c.db.QueryRow("SELECT count(*) FROM acceptances").Scan(&accepted); err != nil || accepted != 0 {
		t.Fatal("copy error accepted science", accepted, err)
	}
}
func ScenarioClaimedLeafEnvironmentIsExplicitAndResourceBounded(t *testing.T, constructors HTTPConstructors) {
	f := setup(t, constructors)
	f.stopValidation()
	t.Setenv("HERMES_CREDENTIAL_SENTINEL", "must-not-inherit")
	t.Setenv("OMP_NUM_THREADS", "999")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	claim, e := f.c.ReserveControllerChild(ctx, "continuation", "env", contracts.ResourceVector{})
	if e != nil {
		t.Fatal(e)
	}
	cmd := exec.Command("/usr/bin/env")
	var out bytes.Buffer
	cmd.Stdout = &out
	if e = runClaimedLeaf(ctx, claim, cmd); e != nil {
		t.Fatal(e)
	}
	value := out.String()
	if strings.Contains(value, "HERMES_CREDENTIAL_SENTINEL") || strings.Contains(value, "999") || !strings.Contains(value, "GOMAXPROCS=1\n") || !strings.Contains(value, "OMP_NUM_THREADS=1\n") {
		t.Fatal("unsafe inherited/unbounded environment", value)
	}
	if e = claim.ObserveWait(ctx, &exec.Cmd{}, errors.New("no observed wait")); e == nil {
		t.Fatal("missing owned wait state accepted")
	}
}
