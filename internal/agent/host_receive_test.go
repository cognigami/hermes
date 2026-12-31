package agent

import (
	"context"
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func receiveCrashWork() contracts.Work {
	w := workFor("receive-original")
	w.Assignment.StopNewUnitsAt = time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	w.Assignment.TerminateAt = w.Assignment.StopNewUnitsAt.Add(time.Minute)
	w.Assignment.HandoffDeadline = w.Assignment.StopNewUnitsAt.Add(2 * time.Minute)
	return w
}
func TestReceiveCrashBoundaryHelper(t *testing.T) {
	marker := -1
	for i, arg := range os.Args {
		if arg == "--receive-crash" {
			marker = i
			break
		}
	}
	if marker < 0 {
		return
	}
	if marker+2 >= len(os.Args) {
		os.Exit(2)
	}
	cfg := hostTestConfig(os.Args[marker+1])
	h, err := openHost(cfg)
	if err != nil {
		os.Exit(2)
	}
	if _, err = h.pollRequest(); err != nil {
		os.Exit(2)
	}
	phase := os.Args[marker+2]
	h.testReceiveBoundary = func(at string) error {
		if at == phase {
			os.Exit(77)
		}
		return nil
	}
	if _, err = h.receive(receiveCrashWork()); err != nil {
		os.Exit(2)
	}
	os.Exit(3)
}
func TestReceiveCrashRecoversOnlyOriginalNeverStartedReceipt(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, phase := range []string{"intent", "journal", "active"} {
		t.Run(phase, func(t *testing.T) {
			root := t.TempDir()
			cfg := hostTestConfig(root)
			command := exec.Command(binary, "-test.run=^TestReceiveCrashBoundaryHelper$", "--", "--receive-crash", root, phase)
			err := command.Run()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 77 {
				t.Fatal("did not crash at owned durable receive boundary", err)
			}
			h, err := openHost(cfg)
			if err != nil {
				t.Fatal("never-started receive was not recoverable", err)
			}
			if phase == "intent" {
				if h.inventory.Receiving == nil || h.inventory.Pending == nil || len(h.active) != 0 {
					t.Fatal("missing first journal was invented as an active/quiescent execution")
				}
				originalPoll := h.inventory.Pending.RequestID
				if _, err = h.receive(workFor("unrelated")); err == nil {
					t.Fatal("receive intent accepted unrelated replacement")
				}
				replay, err := h.pollRequest()
				if err != nil || replay.RequestID != originalPoll {
					t.Fatal("original poll identity was lost", err)
				}
				if _, err = h.receive(receiveCrashWork()); err != nil {
					t.Fatal("exact assignment replay could not finish first journal", err)
				}
			}
			r := h.active["receive-original"]
			if r == nil || r.j.ProcessStarted || len(r.j.Started) != 0 || r.j.Quiescent || r.j.FinalSent || r.j.Uncertain || h.inventory.Receiving != nil || h.inventory.Pending != nil {
				t.Fatal("receive recovery fabricated execution/final facts")
			}
			journal := filepath.Join(r.cfg.Root, "journal.json")
			if err = h.Close(); err != nil {
				t.Fatal(err)
			}
			// Once publication clears the receive marker, loss is NOT repairable by
			// the initial-receive exception, even if the old child never started.
			if err = os.Remove(journal); err != nil {
				t.Fatal(err)
			}
			if damaged, err := openHost(cfg); err == nil {
				damaged.Close()
				t.Fatal("missing published journal was reconstructed without receive intent")
			}
		})
	}
}
func TestConnectedReceiveReplaysOriginalPendingPollBeforeNoStartFinal(t *testing.T) {
	cfg := hostTestConfig(t.TempDir())
	cfg.MaxConcurrent = 1
	cfg.HostID = "host"
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeArgv = []string{binary}
	h, err := openHost(cfg)
	if err != nil {
		t.Fatal(err)
	}
	poll, err := h.pollRequest()
	if err != nil {
		t.Fatal(err)
	}
	requestID := poll.RequestID
	interrupted := errors.New("receive interrupted before journal")
	h.testReceiveBoundary = func(phase string) error {
		if phase == "intent" {
			return interrupted
		}
		return nil
	}
	if _, err = h.receive(receiveCrashWork()); err != interrupted {
		t.Fatal(err)
	}
	if err = h.Close(); err != nil {
		t.Fatal(err)
	}
	polls := 0
	var final contracts.FinalReport
	cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Path {
		case "/v1/poll":
			polls++
			var replay contracts.PollRequest
			if err := contracts.Decode(req.Body, &replay); err != nil {
				return nil, err
			}
			if replay.RequestID != requestID {
				return nil, errors.New("replacement poll ID")
			}
			return shutdownResponse(receiveCrashWork())
		case "/v1/register":
			return shutdownResponse(admissionBudget())
		case "/v1/reconcile":
			return shutdownResponse(contracts.ReconcileResult{SchemaVersion: 1, State: "owned"})
		case "/v1/receipt":
			return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Received: true})
		case "/v1/control/poll":
			<-req.Context().Done()
			return nil, req.Context().Err()
		case "/v1/final":
			if err := contracts.Decode(req.Body, &final); err != nil {
				return nil, err
			}
			return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Quiescent: true})
		default:
			return nil, errors.New("unexpected receive recovery operation")
		}
	})}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	// The fixture intentionally has legacy zero allocation: it must recover the
	// exact receipt, then decline launch/finalize rather than invent admission.
	runErr := Run(ctx, cfg)
	if runErr == nil {
		t.Fatal("legacy fixture unexpectedly executed")
	}
	h, err = openHost(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	r := h.active["receive-original"]
	if polls != 1 || r == nil || r.j.ProcessStarted || !r.j.FinalSent || !r.j.Quiescent || !final.LaunchFailed || len(final.NeverStarted) != 1 {
		t.Fatalf("connected recovery did not reconcile original no-start receipt: polls=%d runner=%v final=%+v error=%v", polls, r != nil, final, runErr)
	}
}

func TestFiniteReceiveWithoutPendingPollRejectsConnectedReplacement(t *testing.T) {
	cfg := hostTestConfig(t.TempDir())
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeArgv = []string{binary}
	h, err := openHost(cfg)
	if err != nil {
		t.Fatal(err)
	}
	interrupted := errors.New("finite first journal not yet published")
	h.testReceiveBoundary = func(phase string) error {
		if phase == "intent" {
			return interrupted
		}
		return nil
	}
	if _, err = h.receive(receiveCrashWork()); err != interrupted {
		t.Fatal(err)
	}
	if err = h.Close(); err != nil {
		t.Fatal(err)
	}
	calls := 0
	cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(*http.Request) (*http.Response, error) {
		calls++
		return nil, errors.New("must not seed unrelated work")
	})}}
	if err = Run(context.Background(), cfg); err == nil || calls != 0 {
		t.Fatal("finite receive seeded connected replacement", err)
	}
	h, err = openHost(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if _, err = h.receive(workFor("foreign")); err == nil {
		t.Fatal("finite receive accepted foreign member")
	}
	if _, err = h.receive(receiveCrashWork()); err != nil {
		t.Fatal("exact sealed member replay did not finish initial receive", err)
	}
}

func TestReceiveMarkerCannotBlessStartedOrIncompleteJournal(t *testing.T) {
	for _, fault := range []string{"started", "incomplete", "foreign-state"} {
		t.Run(fault, func(t *testing.T) {
			cfg := hostTestConfig(t.TempDir())
			h, err := openHost(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = h.pollRequest(); err != nil {
				t.Fatal(err)
			}
			failed := errors.New("controlled receive stop")
			h.testReceiveBoundary = func(at string) error {
				if at == "intent" {
					return failed
				}
				return nil
			}
			if _, err = h.receive(receiveCrashWork()); err != failed {
				t.Fatal(err)
			}
			dir := h.assignmentRoot("receive-original")
			if err = os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			switch fault {
			case "started":
				err = durable(filepath.Join(dir, "journal.json"), journal{Work: receiveCrashWork(), ProcessStarted: true})
			case "incomplete":
				err = os.WriteFile(filepath.Join(dir, "journal.json"), []byte(`{"work":{}}`), 0600)
			case "foreign-state":
				err = os.WriteFile(filepath.Join(dir, "foreign"), []byte("not a first journal"), 0600)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = h.Close(); err != nil {
				t.Fatal(err)
			}
			if damaged, err := openHost(cfg); err == nil {
				damaged.Close()
				t.Fatal("receive intent erased contradictory execution/metadata state")
			}
		})
	}
}
