package agent

import (
	"context"
	"errors"
	"hermes/internal/artifacts"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestResourceStoppedLeafHelper(t *testing.T) {
	if os.Getenv("HERMES_TEST_RESOURCE_STOP_LEAF") != "1" {
		return
	}
	if err := contracts.WriteMessage(os.Stdout, contracts.Message{SchemaVersion: 1, Type: "ready"}); err != nil {
		t.Fatal(err)
	}
	// Remain a live owned leaf after readiness, including if protocol pipes close.
	// Only the actual owned signal and Cmd.Wait establish exit in these fixtures.
	time.Sleep(30 * time.Second)
}
func resourceExecutionRunner(t *testing.T) *runner {
	t.Helper()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "agent")
	if err = os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := artifacts.New(filepath.Join(root, "blobs"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	work := testWork()
	budget := admissionBudget()
	budget.AllowSyntheticBackend = true
	work.Budget = &budget
	work.Assignment.Allocation = budget.Profiles[0].Allocation
	return &runner{cfg: Config{Root: root, RuntimeArgv: []string{binary, "-test.run=^TestResourceStoppedLeafHelper$", "--"}, SyntheticBackend: true, SyntheticPhase: "unit", SyntheticMemoryBytes: 256 << 20}, testEnvironment: []string{"HERMES_TEST_RESOURCE_STOP_LEAF=1"}, j: journal{Work: work}, store: store, received: time.Now()}
}
func TestTypedResourceStopConsumesOnlyMatchingOwnedKillExit(t *testing.T) {
	for _, mode := range []string{"owned-kill", "signal-fatal", "journal-fatal", "different-exit"} {
		t.Run(mode, func(t *testing.T) {
			r := resourceExecutionRunner(t)
			fatal := errors.New("independent owned signal completion failure")
			calls := 0
			r.testSignal = func(process *os.Process, signal os.Signal) error {
				calls++
				if mode == "different-exit" {
					return process.Signal(syscall.SIGTERM)
				}
				if err := process.Signal(signal); err != nil {
					return err
				}
				if mode == "signal-fatal" {
					return fatal
				}
				if mode == "journal-fatal" {
					return os.Rename(r.cfg.Root, r.cfg.Root+"-displaced")
				}
				return nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			err := r.execute(ctx)
			if calls != 1 || r.j.ResourceStop == nil || r.j.ResourceStop.Source != "synthetic_test_event" || r.j.ResourceStop.GrantIndex != 1 || !r.j.Quiescent || r.j.Uncertain {
				t.Fatal("fixture lost real typed event/owned leaf exit", err)
			}
			switch mode {
			case "owned-kill":
				if err != errResourceStopped || !r.terminalPersisted {
					t.Fatal("expected owned SIGKILL became independent assignment failure", err)
				}
			case "signal-fatal":
				if !errors.Is(err, fatal) || err == errResourceStopped {
					t.Fatal("resource event hid independent signal failure", err)
				}
			case "journal-fatal":
				if !errors.Is(err, os.ErrNotExist) || r.terminalPersisted {
					t.Fatal("resource event hid failed durable exit journal", err)
				}
			case "different-exit":
				var exit *exec.ExitError
				if err == errResourceStopped || !errors.As(err, &exit) {
					t.Fatal("nonmatching process exit was absorbed by resource journal", err)
				}
				status, ok := exit.ProcessState.Sys().(syscall.WaitStatus)
				if !ok || status.Signal() != syscall.SIGTERM {
					t.Fatal("fixture did not observe distinct real signal exit", err)
				}
			}
		})
	}
}
func TestTypedResourceStopNeedsResourceAndFinalAcknowledgmentsWithoutCloseFatal(t *testing.T) {
	for _, mode := range []string{"acknowledged", "resource-close-fatal", "final-close-fatal"} {
		t.Run(mode, func(t *testing.T) {
			r := resourceExecutionRunner(t)
			fatal := errors.New("independent typed-stop response close failure")
			var resourceCalls, finalCalls atomic.Int64
			r.cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
				var ack any = contracts.Acknowledgment{SchemaVersion: 1, Received: true}
				closeFatal := false
				switch req.URL.Path {
				case "/v1/control/poll":
					<-req.Context().Done()
					return nil, req.Context().Err()
				case "/v1/reconcile":
					ack = contracts.ReconcileResult{SchemaVersion: 1, State: "quiescent_pending_delivery"}
				case "/v1/resource-stop":
					resourceCalls.Add(1)
					closeFatal = mode == "resource-close-fatal"
				case "/v1/final":
					finalCalls.Add(1)
					ack = contracts.Acknowledgment{SchemaVersion: 1, Quiescent: true}
					closeFatal = mode == "final-close-fatal"
				case "/v1/receipt":
				default:
					return nil, errors.New("unexpected typed resource-stop operation")
				}
				response, err := shutdownResponse(ack)
				if err != nil {
					return nil, err
				}
				if closeFatal {
					response.Body = acquisitionCloseFailure{ReadCloser: response.Body, err: fatal}
				}
				return response, nil
			})}}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			err := r.assignment(ctx)
			if !r.j.Quiescent || r.j.Uncertain || resourceCalls.Load() != 1 {
				t.Fatal("typed stop lost positive exit or retried independent close failure", err)
			}
			if mode == "acknowledged" {
				if err != nil || !r.j.ResourceStopAcknowledged || !r.j.FinalSent || finalCalls.Load() != 1 {
					t.Fatal("positively acknowledged typed stop prevented host continuation", err)
				}
				return
			}
			if !errors.Is(err, fatal) || completedAssignment(err) || r.j.FinalSent {
				t.Fatal("typed stop hid independent acknowledgment cleanup failure", err)
			}
			if mode == "resource-close-fatal" {
				if r.j.ResourceStopAcknowledged || finalCalls.Load() != 0 {
					t.Fatal("failed resource acknowledgment advanced final state")
				}
			} else if !r.j.ResourceStopAcknowledged || finalCalls.Load() != 1 {
				t.Fatal("final close failure was retried or resource ACK lost")
			}
		})
	}
}
