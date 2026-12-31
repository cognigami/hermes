package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hermes/internal/controllerclient"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"hermes/internal/artifacts"
	"hermes/internal/contracts"
	"hermes/internal/platform"
)

func shutdownResponse(value any) (*http.Response, error) {
	body, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(body))}, nil
}
func shutdownAwait(t *testing.T, ready <-chan struct{}) {
	t.Helper()
	select {
	case <-ready:
	case <-time.After(3 * time.Second):
		t.Fatal("owned shutdown barrier timed out")
	}
}

func TestRunCancellationJoinsAllOutstandingAssignmentErrorsBeforeHostClose(t *testing.T) {
	root := t.TempDir()
	cfg := hostTestConfig(root)
	cfg.HostID, cfg.MaxConcurrent = "host", 3
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeArgv = []string{binary} // Never launched: retained work is quiescent.
	h, err := openHost(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"first", "second"} {
		runner, receiveErr := h.receive(workFor(id))
		if receiveErr != nil {
			h.Close()
			t.Fatal(receiveErr)
		}
		runner.j.Quiescent, runner.j.ReceiptAcknowledged = true, true
		if err = runner.save(); err != nil {
			h.Close()
			t.Fatal(err)
		}
	}
	if err = h.Close(); err != nil {
		t.Fatal(err)
	}
	budget := admissionBudget()
	budget.Approval.MaxAssignments = 3
	fatal := map[string]*controllerclient.HTTPError{"first": {Status: 400, Body: "first reconciliation failure"}, "second": {Status: 403, Body: "second reconciliation failure"}}
	ready := map[string]chan struct{}{"first": make(chan struct{}), "second": make(chan struct{})}
	release := map[string]chan struct{}{"first": make(chan struct{}), "second": make(chan struct{})}
	var releaseFirst, releaseSecond sync.Once
	unblock := func() {
		releaseFirst.Do(func() { close(release["first"]) })
		releaseSecond.Do(func() { close(release["second"]) })
	}
	pollEntered := make(chan struct{})
	var pollOnce sync.Once
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(request *http.Request) (*http.Response, error) {
		switch request.URL.Path {
		case "/v1/register":
			return shutdownResponse(budget)
		case "/v1/poll":
			pollOnce.Do(func() { close(pollEntered) })
			<-request.Context().Done()
			return nil, request.Context().Err()
		case "/v1/reconcile":
			var report contracts.ReconcileRequest
			if err := contracts.Decode(request.Body, &report); err != nil {
				return nil, err
			}
			if report.Revision == 1 {
				return shutdownResponse(contracts.ReconcileResult{SchemaVersion: 1, State: "owned"})
			}
			channel, ok := ready[report.AssignmentID]
			if !ok {
				return nil, errors.New("unexpected retained assignment")
			}
			close(channel)
			<-release[report.AssignmentID]
			// A structured fatal transport cause survives http.Client's wrapping,
			// even after cancellation. No invented final or success response.
			return nil, fatal[report.AssignmentID]
		case "/v1/control/poll":
			<-request.Context().Done()
			return nil, request.Context().Err()
		case "/v1/receipt":
			return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Received: true})
		default:
			return nil, fmt.Errorf("unexpected shutdown operation %s", request.URL.Path)
		}
	})}}
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	joined := false
	defer func() {
		cancel()
		unblock()
		if !joined {
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Error("Run did not join owned assignment goroutines")
			}
		}
	}()
	shutdownAwait(t, ready["first"])
	shutdownAwait(t, ready["second"])
	shutdownAwait(t, pollEntered)
	cancel() // The main poll exits while BOTH assignment results are still held.
	if other, err := openHost(cfg); err == nil {
		other.Close()
		t.Fatal("host authority released before its assignments joined")
	}
	releaseFirst.Do(func() { close(release["first"]) })
	select {
	case err := <-done:
		joined = true
		t.Fatal("Run returned with another assignment still owned", err)
	default:
	}
	if other, err := openHost(cfg); err == nil {
		other.Close()
		t.Fatal("host authority released while second assignment remained owned")
	}
	releaseSecond.Do(func() { close(release["second"]) })
	select {
	case err = <-done:
		joined = true
	case <-time.After(3 * time.Second):
		t.Fatal("Run failed to finish after both owned completions were released")
	}
	if !errors.Is(err, context.Canceled) || !errors.Is(err, fatal["first"]) || !errors.Is(err, fatal["second"]) {
		t.Fatal("cancellation or buffered fatal siblings lost", err)
	}
	reopened, err := openHost(cfg)
	if err != nil {
		t.Fatal("host root still held after all workers joined", err)
	}
	if err = reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAssignmentJoinsPrimaryAndOwnedControlDeliveryErrors(t *testing.T) {
	root := t.TempDir()
	store, err := artifacts.New(filepath.Join(root, "blobs"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	primary := &controllerclient.HTTPError{Status: 400, Body: "reconciliation failure"}
	control := &controllerclient.HTTPError{Status: 403, Body: "control failure"}
	delivery := &controllerclient.HTTPError{Status: 409, Body: "delivery failure"}
	controlReady, deliveryReady, reportReady := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	client := &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(request *http.Request) (*http.Response, error) {
		switch request.URL.Path {
		case "/v1/reconcile":
			close(reportReady)
			return nil, primary
		case "/v1/control/poll":
			close(controlReady)
			<-release
			return nil, control
		case "/v1/receipt":
			close(deliveryReady)
			<-release
			return nil, delivery
		default:
			return nil, fmt.Errorf("unexpected assignment operation %s", request.URL.Path)
		}
	})}}
	// A nonquiescent owner owns execution controls; delivery-only quiescent
	// recovery deliberately omits that irrelevant loop.
	r := &runner{cfg: Config{Root: root, Client: client, RuntimeArgv: []string{filepath.Join(root, "missing-application")}}, store: store, j: journal{Work: testWork()}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	done := make(chan error, 1)
	go func() { done <- r.assignment(ctx) }()
	joined := false
	defer func() {
		cancel()
		unblock()
		if !joined {
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Error("assignment cleanup did not join")
			}
		}
	}()
	shutdownAwait(t, reportReady)
	shutdownAwait(t, controlReady)
	shutdownAwait(t, deliveryReady)
	unblock() // Fatal loop returns arrive only during assignment's owned cleanup.
	select {
	case err = <-done:
		joined = true
	case <-time.After(3 * time.Second):
		t.Fatal("assignment did not join its loops")
	}
	if !errors.Is(err, primary) || !errors.Is(err, control) || !errors.Is(err, delivery) {
		t.Fatal("primary/control/delivery cause lost", err)
	}
}

func TestAssignmentKeepsExecutionFailureWhenReportingIsCanceled(t *testing.T) {
	for _, cancellationPath := range []string{"/v1/reconcile", "/v1/final"} {
		t.Run(cancellationPath, func(t *testing.T) {
			root := t.TempDir()
			store, err := artifacts.New(filepath.Join(root, "blobs"), 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			client := &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(request *http.Request) (*http.Response, error) {
				if request.URL.Path == cancellationPath {
					cancel() // Cancel the actual caller at the selected report boundary.
					return nil, context.Canceled
				}
				switch request.URL.Path {
				case "/v1/reconcile":
					return shutdownResponse(contracts.ReconcileResult{SchemaVersion: 1, State: "owned"})
				case "/v1/receipt":
					return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Received: true})
				case "/v1/control/poll":
					<-request.Context().Done()
					return nil, request.Context().Err()
				default:
					return nil, fmt.Errorf("unexpected failed execution operation %s", request.URL.Path)
				}
			})}}
			r := &runner{cfg: Config{Root: root, Client: client, RuntimeArgv: []string{filepath.Join(root, "missing-application")}}, store: store, j: journal{Work: testWork()}, received: time.Now()}
			err = r.assignment(ctx)
			if !errors.Is(err, os.ErrNotExist) || !errors.Is(err, context.Canceled) || platform.IsPureCancellation(err) {
				t.Fatal("execution failure became apparently pure cancellation", err)
			}
		})
	}
}

func TestSuccessfulAssignmentDoesNotReturnOwnedControlCancellation(t *testing.T) {
	root := t.TempDir()
	store, err := artifacts.New(filepath.Join(root, "blobs"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	client := &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(request *http.Request) (*http.Response, error) {
		switch request.URL.Path {
		case "/v1/reconcile":
			return shutdownResponse(contracts.ReconcileResult{SchemaVersion: 1, State: "owned"})
		case "/v1/control/poll":
			<-request.Context().Done()
			return nil, request.Context().Err()
		case "/v1/receipt":
			return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Received: true})
		case "/v1/final":
			return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Quiescent: true})
		default:
			return nil, fmt.Errorf("unexpected successful assignment operation %s", request.URL.Path)
		}
	})}}
	r := &runner{cfg: Config{Root: root, Client: client}, store: store, j: journal{Work: testWork(), Quiescent: true}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err = r.assignment(ctx); err != nil {
		t.Fatal("owned control-loop cancellation changed successful assignment", err)
	}
	if !r.j.FinalSent {
		t.Fatal("successful final was not retained")
	}
}

func TestHostCloseReportsOwnedLockFailureAndStillClosesSpool(t *testing.T) {
	h, err := openHost(hostTestConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if err = h.initializeLocalSpool(); err != nil {
		t.Fatal(err)
	}
	if err = h.lock.Close(); err != nil {
		t.Fatal(err)
	}
	err = h.Close()
	if !errors.Is(err, os.ErrClosed) {
		t.Fatal("owned lock close error lost", err)
	}
	if h.spool.db != nil || h.spool.fs != nil {
		t.Fatal("lock failure prevented closing owned spool handles")
	}
}
