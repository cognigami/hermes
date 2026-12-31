package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
	"hermes/internal/controllerclient"
)

func managedLogLines(events ...controller.ManagedLogEvent) []byte {
	var body bytes.Buffer
	for _, event := range events {
		_ = json.NewEncoder(&body).Encode(event)
	}
	return body.Bytes()
}
func managedLogSample(id string) (controller.ManagedLogEvent, controller.ManagedLogEvent) {
	return controller.ManagedLogEvent{SchemaVersion: 1, OwnerID: id, Type: "log", Log: &kaggle.CPULogEntry{Data: "tick\n", StreamName: "stdout", Time: json.RawMessage(`1.5`)}}, controller.ManagedLogEvent{SchemaVersion: 1, OwnerID: id, Type: "end", Reason: "end_of_log"}
}

func TestManagedLogsCLIExactPathOneRequestAndExplicitTerminal(t *testing.T) {
	id := "owner?slot=one&value#fragment%+ space"
	log, end := managedLogSample(id)
	want := managedLogLines(log, end)
	calls := 0
	client := workflowCLIClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodGet || r.URL.EscapedPath() != "/v1/managed-sessions/"+url.PathEscape(id)+"/logs" || r.URL.RawQuery != "" || r.ContentLength != 0 || r.Header.Get("Accept") != "application/x-ndjson" {
			t.Error("log request did not retain exact escaped identity")
		}
		w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
		_, _ = w.Write(want)
	})
	client.HTTP.Timeout = 10 * time.Second
	var output bytes.Buffer
	if handled, err := runManagedLogsCommand(context.Background(), client, []string{"managed-logs", id}, &output); !handled || err != nil {
		t.Fatal(handled, err)
	}
	if calls != 1 || !bytes.Equal(output.Bytes(), want) || client.HTTP.Timeout != 10*time.Second || client.HTTP.CheckRedirect != nil {
		t.Fatal("request repeated, events changed or shared client modified")
	}
}

func TestManagedLogsCLIRejectsInvalidInputBeforeIO(t *testing.T) {
	for _, args := range [][]string{{"managed-logs"}, {"managed-logs", "one", "two"}, {"managed-logs", ""}, {"managed-logs", "nested/id"}, {"managed-logs", "bad\x00id"}, {"managed-logs", "bad\nid"}, {"managed-logs", strings.Repeat("x", 257)}} {
		if handled, err := runManagedLogsCommand(context.Background(), nil, args, io.Discard); !handled || err == nil {
			t.Fatal("invalid command reached IO", args)
		}
	}
	for _, args := range [][]string{nil, {"managed-status", "owner"}, {"status", "run"}} {
		if handled, err := runManagedLogsCommand(context.Background(), nil, args, io.Discard); handled || err != nil {
			t.Fatal("other command intercepted")
		}
	}
}

func TestManagedLogsCLIPrefixIsNotSuccessWithoutTerminal(t *testing.T) {
	log, end := managedLogSample("owner")
	for name, body := range map[string][]byte{
		"empty":                   nil,
		"prefix only":             managedLogLines(log),
		"unterminated final line": bytes.TrimSuffix(managedLogLines(end), []byte("\n")),
		"wrong owner":             managedLogLines(controller.ManagedLogEvent{SchemaVersion: 1, OwnerID: "other", Type: "end", Reason: "eof"}),
		"wrong schema":            []byte("{\"schema_version\":2,\"owner_id\":\"owner\",\"type\":\"end\",\"reason\":\"eof\"}\n"),
		"secret unknown field":    []byte("{\"schema_version\":1,\"owner_id\":\"owner\",\"type\":\"end\",\"reason\":\"eof\",\"url\":\"PRIVATE-CAPABILITY-SENTINEL\"}\n"),
		"unsafe reason":           []byte("{\"schema_version\":1,\"owner_id\":\"owner\",\"type\":\"error\",\"reason\":\"PRIVATE-CAPABILITY-SENTINEL\"}\n"),
	} {
		t.Run(name, func(t *testing.T) {
			client := workflowCLIClient(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/x-ndjson")
				_, _ = w.Write(body)
			})
			var output bytes.Buffer
			_, err := runManagedLogsCommand(context.Background(), client, []string{"managed-logs", "owner"}, &output)
			if !errors.Is(err, controllerclient.ErrProtocol) || strings.Contains(err.Error(), "PRIVATE-CAPABILITY-SENTINEL") {
				t.Fatal("incomplete/unsafe stream accepted or error leaked", err)
			}
			if name == "prefix only" && !bytes.Equal(output.Bytes(), managedLogLines(log)) {
				t.Fatal("usable prefix lost")
			}
		})
	}
}

func TestManagedLogsCLIReportsSafeFailureWithoutRetry(t *testing.T) {
	for _, status := range []int{http.StatusFound, http.StatusForbidden, http.StatusTooManyRequests, http.StatusInternalServerError} {
		calls := 0
		client := workflowCLIClient(t, func(w http.ResponseWriter, r *http.Request) {
			calls++
			w.Header().Set("Location", "/PRIVATE-CAPABILITY-SENTINEL")
			http.Error(w, "PRIVATE-CAPABILITY-SENTINEL", status)
		})
		var output bytes.Buffer
		_, err := runManagedLogsCommand(context.Background(), client, []string{"managed-logs", "owner"}, &output)
		var remote *controllerclient.HTTPError
		if !errors.As(err, &remote) || remote.Status != status || strings.Contains(err.Error(), "PRIVATE-CAPABILITY-SENTINEL") || output.Len() != 0 || calls != 1 {
			t.Fatal("HTTP failure leaked/followed/retried", err)
		}
	}
	failure := controller.ManagedLogEvent{SchemaVersion: 1, OwnerID: "owner", Type: "error", Reason: "provider_error", HTTPStatus: 429}
	client := workflowCLIClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = w.Write(managedLogLines(failure))
	})
	var output bytes.Buffer
	if _, err := runManagedLogsCommand(context.Background(), client, []string{"managed-logs", "owner"}, &output); err == nil || !strings.Contains(err.Error(), "429") || !bytes.Equal(output.Bytes(), managedLogLines(failure)) {
		t.Fatal("terminal source error became success", err)
	}
}

func TestManagedLogsCLIEnforcesFrameAndTotalBounds(t *testing.T) {
	log, end := managedLogSample("owner")
	big := log
	entry := *log.Log
	entry.Data = strings.Repeat("x", controller.MaxManagedLogRecordBytes)
	big.Log = &entry
	for _, body := range [][]byte{managedLogLines(big, end), bytes.Repeat(managedLogLines(log), controller.MaxManagedLogBytes/len(managedLogLines(log))+1)} {
		client := workflowCLIClient(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write(body)
		})
		var output bytes.Buffer
		if _, err := runManagedLogsCommand(context.Background(), client, []string{"managed-logs", "owner"}, &output); !errors.Is(err, controllerclient.ErrProtocol) || output.Len() > controller.MaxManagedLogBytes {
			t.Fatal("log byte bound bypassed", err)
		}
	}
}

type managedLogRoundTrip func(*http.Request) (*http.Response, error)

func (f managedLogRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type managedLogBody struct {
	io.Reader
	closeErr error
	closed   atomic.Int64
}

func (b *managedLogBody) Close() error { b.closed.Add(1); return b.closeErr }

func TestManagedLogsCLIPreservesCloseAndWriterFailures(t *testing.T) {
	_, end := managedLogSample("owner")
	closeFailure := errors.New("PRIVATE-CAPABILITY-SENTINEL close")
	body := &managedLogBody{Reader: bytes.NewReader(managedLogLines(end)), closeErr: closeFailure}
	client := &controllerclient.Client{URL: "https://controller.invalid", HTTP: &http.Client{Transport: managedLogRoundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/x-ndjson"}}, Body: body}, nil
	})}}
	if _, err := runManagedLogsCommand(context.Background(), client, []string{"managed-logs", "owner"}, io.Discard); !errors.Is(err, closeFailure) || strings.Contains(err.Error(), "PRIVATE-CAPABILITY-SENTINEL") || body.closed.Load() != 1 {
		t.Fatal("independent Close failure swallowed/exposed or repeated", err)
	}
	body = &managedLogBody{Reader: bytes.NewReader(managedLogLines(end))}
	writeFailure := errors.New("stdout failed")
	if _, err := runManagedLogsCommand(context.Background(), client, []string{"managed-logs", "owner"}, managedCLIWriteFailure{writeFailure}); !errors.Is(err, writeFailure) || body.closed.Load() != 1 {
		t.Fatal("writer failure lost or response unclosed", err)
	}
}

type managedLogBlockedBody struct {
	entered, closed     chan struct{}
	readOnce, closeOnce sync.Once
}

func (b *managedLogBlockedBody) Read([]byte) (int, error) {
	b.readOnce.Do(func() { close(b.entered) })
	<-b.closed
	return 0, io.ErrClosedPipe
}
func (b *managedLogBlockedBody) Close() error { b.closeOnce.Do(func() { close(b.closed) }); return nil }

func TestManagedLogsCLICancellationClosesAndJoins(t *testing.T) {
	body := &managedLogBlockedBody{entered: make(chan struct{}), closed: make(chan struct{})}
	client := &controllerclient.Client{URL: "https://controller.invalid", HTTP: &http.Client{Timeout: 10 * time.Second, Transport: managedLogRoundTrip(func(r *http.Request) (*http.Response, error) {
		deadline, ok := r.Context().Deadline()
		if !ok || time.Until(deadline) < controller.ManagedLogTimeout {
			t.Error("command-specific observation timeout missing")
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/x-ndjson"}}, Body: body}, nil
	})}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := runManagedLogsCommand(ctx, client, []string{"managed-logs", "owner"}, io.Discard)
		done <- err
	}()
	select {
	case <-body.entered:
	case <-time.After(time.Second):
		t.Fatal("body read never started")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || client.HTTP.Timeout != 10*time.Second {
			t.Fatal("cancellation hidden or shared timeout changed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled command did not join body closure")
	}
}
