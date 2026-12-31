package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

type observationRoundTrip func(*http.Request) (*http.Response, error)

func (f observationRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func observationLogProvider(t *testing.T, owner ManagedSession, transport observationRoundTrip) *kaggle.CPUHTTP {
	t.Helper()
	provider, err := kaggle.NewCPUHTTP(kaggle.CPUHTTPConfig{Endpoint: "https://logs.invalid", Client: &http.Client{Transport: transport}, Authorize: func(*http.Request) error { return nil }, Owner: owner.Execution.Owner, Slug: owner.Execution.Slug, KnownExecution: owner.Execution, MaxSourceBytes: kaggle.MaxPreparedSourceBytes, MaxOutputBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	return provider
}

func requireManagedLogStage(t *testing.T, err error, stage ManagedLogReadStage, cause error) *ManagedLogReadError {
	t.Helper()
	var failure *ManagedLogReadError
	if !errors.As(err, &failure) || failure.Stage != stage || failure.Unwrap() != cause || strings.Contains(err.Error(), "private-cause") {
		t.Fatalf("wrong or unsafe pre-read failure: stage=%v err=%v", stage, err)
	}
	return failure
}

func TestManagedLogReadOperationPreReadStages(t *testing.T) {
	f, owner, _ := drGraph(t)
	ctx := context.Background()
	called := false
	source := func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) {
		called = true
		return nil, nil
	}
	_, err := f.c.ReadManagedLogs(ctx, "missing", source, nil)
	requireManagedLogStage(t, err, ManagedLogReadOwner, sql.ErrNoRows)
	if called {
		t.Fatal("missing owner reached source")
	}
	for _, cause := range []error{nil, errors.New("private-cause"), ErrManagedUnavailable} {
		_, err = f.c.ReadManagedLogs(ctx, owner.ID, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { return nil, cause }, nil)
		requireManagedLogStage(t, err, ManagedLogReadSource, cause)
	}
	_, err = f.c.ReadManagedLogs(ctx, owner.ID, nil, nil)
	requireManagedLogStage(t, err, ManagedLogReadSource, nil)

	loaded, err := f.c.managedLogOwner(ctx, owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = readManagedLogs(canceled, loaded, source, nil)
	requireManagedLogStage(t, err, ManagedLogReadCanceled, context.Canceled)
	if called {
		t.Fatal("canceled pre-source phase invoked callback")
	}
	// Cancellation during the preceding owner lookup remains Owner-stage, not
	// the later no-response cancellation gate.
	_, err = f.c.ReadManagedLogs(canceled, owner.ID, source, nil)
	requireManagedLogStage(t, err, ManagedLogReadOwner, context.Canceled)

	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	loaded.Execution = nil
	if err = managedSave(tx, loaded); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	_, err = f.c.ReadManagedLogs(ctx, owner.ID, source, nil)
	requireManagedLogStage(t, err, ManagedLogReadOwner, ErrManagedUnavailable)
	if called {
		t.Fatal("unverified execution reached source")
	}
}

func TestManagedLogReadOperationDetachedOriginalExecution(t *testing.T) {
	f, owner, _ := drGraph(t)
	before := encoded(owner)
	f.c.store.TestObserveOpen = func(string) { t.Error("log metadata opened artifact payload") }
	exact := *owner.Execution
	calls := 0
	provider := observationLogProvider(t, owner, func(request *http.Request) (*http.Response, error) {
		calls++
		var body map[string]any
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil || body["kernelSlug"] != exact.Slug || body["versionLabel"] != "v7" || request.URL.Path != "/v1/kernels.KernelsApiService/GetKernelSessionLogsStream" {
			t.Error("log read changed original exact execution", err, body)
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`[{"data":"observed","stream_name":"stdout","time":1}]`))}, nil
	})
	loaded := managedOwnerCopy(owner)
	for _, sourcePhaseOnly := range []bool{false, true} {
		entries := 0
		source := func(_ context.Context, view ManagedSession) (*kaggle.CPUHTTP, error) {
			view.Execution.Version++
			view.Input.Slug = "detached-input"
			view.PreparedSource.Digest = contracts.Hash([]byte("detached source"))
			if sourcePhaseOnly {
				// The helper must also snapshot the execution before invoking
				// a callback that can mutate an externally retained owner view.
				loaded.Execution.Version++
			}
			return provider, nil
		}
		emit := func(entry kaggle.CPULogEntry) error {
			entries++
			if entry.Data != "observed" || entry.StreamName != "stdout" {
				t.Error("log entry changed", entry)
			}
			return nil
		}
		var end string
		var err error
		if sourcePhaseOnly {
			end, err = readManagedLogs(context.Background(), loaded, source, emit)
		} else {
			end, err = f.c.ReadManagedLogs(context.Background(), owner.ID, source, emit)
		}
		if err != nil || end != "eof" || entries != 1 {
			t.Fatal("exact detached log read failed", end, entries, err)
		}
	}
	after, err := f.c.ManagedSession(context.Background(), owner.ID)
	if err != nil || !bytes.Equal(before, encoded(after)) || calls != 2 || ingressCount(t, f.c, "ingress_transfers") != 0 || ingressCount(t, f.c, "candidates") != 0 {
		t.Fatal("observation changed owner/admission/science", err, calls)
	}
}

func TestManagedLogReadOperationKeepsProviderErrorOrigins(t *testing.T) {
	callbackBound := errors.New("synthetic callback output bound")
	f, owner, _ := drGraph(t)
	for _, mode := range []string{"output-bound", "protocol", "close-deadline", "remote", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			provider := observationLogProvider(t, owner, func(*http.Request) (*http.Response, error) {
				if mode == "deadline" {
					return nil, context.DeadlineExceeded
				}
				media, status := "application/json", 200
				if mode == "protocol" {
					media = "text/html"
				}
				if mode == "remote" {
					status = 429
				}
				var body io.ReadCloser = io.NopCloser(strings.NewReader(`[{"data":"observed","time":1}]`))
				if mode == "close-deadline" {
					body = &managedLogsCloseBody{Reader: strings.NewReader(`[]`), cause: context.DeadlineExceeded}
				}
				return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {media}}, Body: body}, nil
			})
			_, err := f.c.ReadManagedLogs(context.Background(), owner.ID, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { return provider, nil }, func(kaggle.CPULogEntry) error {
				if mode == "output-bound" {
					return callbackBound
				}
				return nil
			})
			var preRead *ManagedLogReadError
			if err == nil || errors.As(err, &preRead) {
				t.Fatal("provider outcome became a pre-read stage", err)
			}
			switch mode {
			case "output-bound":
				if err != callbackBound {
					t.Fatal("output bound identity changed", err)
				}
			case "protocol":
				var protocol *kaggle.CPULogProtocolError
				if !errors.As(err, &protocol) || ManagedLogOnlyDeadline(err) {
					t.Fatal("protocol origin lost", err)
				}
			case "close-deadline":
				var closure *kaggle.CPUResponseCloseError
				if !errors.As(err, &closure) || !errors.Is(err, context.DeadlineExceeded) || ManagedLogOnlyDeadline(err) {
					t.Fatal("close deadline became normal timeout", err)
				}
			case "remote":
				var remote *kaggle.CPUHTTPError
				if !errors.As(err, &remote) || remote.Status != 429 {
					t.Fatal("remote status lost", err)
				}
			case "deadline":
				if !errors.Is(err, context.DeadlineExceeded) || !ManagedLogOnlyDeadline(err) {
					t.Fatal("original deadline tree changed", err)
				}
			}
		})
	}
}

func requireManagedArchiveStage(t *testing.T, err error, stage ManagedOutputArchiveStage, cause error) {
	t.Helper()
	var failure *ManagedOutputArchiveError
	if !errors.As(err, &failure) || failure.Stage != stage || !errors.Is(err, cause) || strings.Contains(err.Error(), "private-cause") {
		t.Fatalf("wrong or unsafe archive failure: stage=%v err=%v", stage, err)
	}
}

func TestManagedOutputArchiveOperationStagesAndCauses(t *testing.T) {
	f, owner, _ := drGraph(t)
	request := managedArchiveRequest(t, owner)
	called := false
	source := func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { called = true; return nil, nil }
	changed := request
	changed.Action.BundleDigest = contracts.Hash([]byte("foreign bundle"))
	_, err := f.c.OpenManagedOutputArchive(context.Background(), changed, source)
	requireManagedArchiveStage(t, err, ManagedOutputArchiveBinding, ErrManagedInvalid)
	changed = request
	changed.Action.OwnerID = "missing"
	_, err = f.c.OpenManagedOutputArchive(context.Background(), changed, source)
	requireManagedArchiveStage(t, err, ManagedOutputArchiveBinding, sql.ErrNoRows)
	if called {
		t.Fatal("unbound archive reached source")
	}
	for _, cause := range []error{nil, errors.New("private-cause"), ErrManagedUnavailable} {
		_, err = f.c.OpenManagedOutputArchive(context.Background(), request, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { return nil, cause })
		var failure *ManagedOutputArchiveError
		if !errors.As(err, &failure) || failure.Stage != ManagedOutputArchiveSource || failure.Unwrap() != cause || strings.Contains(err.Error(), "private-cause") {
			t.Fatal("source error/nil provider stage changed", err)
		}
	}
	_, err = f.c.OpenManagedOutputArchive(context.Background(), request, nil)
	var failure *ManagedOutputArchiveError
	if !errors.As(err, &failure) || failure.Stage != ManagedOutputArchiveSource || failure.Unwrap() != nil {
		t.Fatal("nil source was not safely refused", err)
	}
	cause := errors.New("private-cause")
	provider := observationLogProvider(t, owner, func(*http.Request) (*http.Response, error) { return nil, cause })
	_, err = f.c.OpenManagedOutputArchive(context.Background(), request, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { return provider, nil })
	requireManagedArchiveStage(t, err, ManagedOutputArchiveDownload, cause)
}

func TestManagedOutputArchiveOperationDetachedOriginalBinding(t *testing.T) {
	for _, version := range []int{0, contracts.MemoryDiagnosticsVersion} {
		f := fcNew(t)
		fcSubmit(t, f.c, "observation", nil)
		owner, envelope := fcPlan(t, f)
		prepared := cfrPrepareWithMemoryVersion(t, f, owner, envelope, version)
		execution := kaggle.Ref{Owner: "synthetic", Slug: "exact-" + owner.ID, Version: 7, Private: true}
		owner, err := f.c.managedFinish(context.Background(), prepared.owner, func(current *ManagedSession) error {
			current.Execution = &execution
			current.Phase = ManagedCollecting
			return nil
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		before := encoded(owner)
		request := managedArchiveRequest(t, owner)
		for _, maximum := range []int64{1024, 4} {
			request.Limits.MaxArchiveBytes = maximum
			var calls atomic.Int32
			body := &managedLogsCloseBody{Reader: strings.NewReader("original archive entity")}
			provider := managedArchiveProvider(t, owner, body, &calls)
			archive, err := f.c.OpenManagedOutputArchive(context.Background(), request, func(_ context.Context, view ManagedSession) (*kaggle.CPUHTTP, error) {
				view.Execution.Version++
				view.Input.Slug = "detached-input"
				view.PreparedSource.Digest = contracts.Hash([]byte("detached-source"))
				return provider, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if archive.PublicationPrefix != "compact" || archive.MemoryDiagnosticsVersion != version || body.closed.Load() != 0 || calls.Load() != 2 {
				archive.Content.Close()
				t.Fatal("original metadata/execution or closure ownership changed", archive.PublicationPrefix, archive.MemoryDiagnosticsVersion, calls.Load())
			}
			data, readErr := io.ReadAll(archive.Content)
			closeErr := archive.Content.Close()
			if maximum == 1024 && (readErr != nil || string(data) != "original archive entity") || maximum == 4 && readErr == nil || closeErr != nil || body.closed.Load() != 1 {
				t.Fatal("explicit archive byte limit/closure changed", len(data), readErr, closeErr)
			}
		}
		after, err := f.c.ManagedSession(context.Background(), owner.ID)
		if err != nil || !bytes.Equal(before, encoded(after)) || ingressCount(t, f.c, "ingress_transfers") != 0 || ingressCount(t, f.c, "candidates") != 0 {
			t.Fatal("archive observation changed owner/admission/science", err)
		}
	}
}
