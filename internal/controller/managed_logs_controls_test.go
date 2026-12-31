package controller

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

type managedLogsRoundTrip func(*http.Request) (*http.Response, error)

func (f managedLogsRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type managedLogsCloseBody struct {
	io.Reader
	cause  error
	closed atomic.Int64
}

func (b *managedLogsCloseBody) Close() error { b.closed.Add(1); return b.cause }

func ScenarioManagedLogsCloseFailureCannotBecomeSuccessfulEnd(t *testing.T, constructors HTTPConstructors) {
	f, owner, _ := drGraph(t)
	fatal := errors.New("https://private/DO-NOT-LOG-CAPABILITY")
	body := &managedLogsCloseBody{Reader: strings.NewReader(`[{"data":"published diagnostic","time":1}]`), cause: fatal}
	provider, err := kaggle.NewCPUHTTP(kaggle.CPUHTTPConfig{Endpoint: "https://logs.invalid", Client: &http.Client{Transport: managedLogsRoundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: body}, nil
	})}, Authorize: func(*http.Request) error { return nil }, Owner: owner.Execution.Owner, Slug: owner.Execution.Slug, KnownExecution: owner.Execution, MaxSourceBytes: kaggle.MaxPreparedSourceBytes, MaxOutputBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	wire := fcpWire(t, constructors.Approvals(f.c, nil, nil, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { return provider, nil }))
	code, raw := managedLogsGet(t, wire.operator, "/v1/managed-sessions/"+owner.ID+"/logs")
	if code != 200 || strings.Contains(string(raw), "DO-NOT-LOG") {
		t.Fatal(code, string(raw))
	}
	events := managedLogsEvents(t, raw)
	if len(events) != 2 || events[0].Type != "log" || events[1].Type != "error" || events[1].Reason != "provider_error" || body.closed.Load() != 1 || ingressCount(t, f.c, "ingress_transfers") != 0 {
		t.Fatal(events, body.closed.Load())
	}
}

func TestManagedLogsDeadlineCloseOriginIsNotNormalTimeLimit(t *testing.T) {
	f, owner, _ := drGraph(t)
	body := &managedLogsCloseBody{Reader: strings.NewReader(`[]`), cause: context.DeadlineExceeded}
	provider, err := kaggle.NewCPUHTTP(kaggle.CPUHTTPConfig{Endpoint: "https://logs.invalid", Client: &http.Client{Transport: managedLogsRoundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: body}, nil
	})}, Authorize: func(*http.Request) error { return nil }, Owner: owner.Execution.Owner, Slug: owner.Execution.Slug, KnownExecution: owner.Execution, MaxSourceBytes: kaggle.MaxPreparedSourceBytes, MaxOutputBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	_, err = provider.ReadLogs(context.Background(), *owner.Execution, func(kaggle.CPULogEntry) error { return nil })
	if !errors.Is(err, context.DeadlineExceeded) || ManagedLogOnlyDeadline(errors.Join(context.DeadlineExceeded, err)) {
		t.Fatal("close-origin deadline hidden by observation cutoff", err)
	}
	if ingressCount(t, f.c, "ingress_transfers") != 0 {
		t.Fatal("test unexpectedly claimed ingress")
	}
}

func ScenarioManagedLogsOriginalMetadataGuardsBeforeSourceIO(t *testing.T, constructors HTTPConstructors) {
	for _, tc := range []struct {
		name   string
		change func(*ManagedSession)
	}{
		{"no-input", func(o *ManagedSession) { o.Input = nil }},
		{"no-pin", func(o *ManagedSession) { o.PreparedSource = nil }},
		{"pin-not-in-catalog", func(o *ManagedSession) {
			o.PreparedSource = &contracts.Artifact{Digest: contracts.Hash([]byte("not in source catalog")), Size: 12}
		}},
		{"wrong-bundle", func(o *ManagedSession) { o.BundleDigest = contracts.Hash([]byte("foreign bundle")) }},
		{"not-private", func(o *ManagedSession) { copy := *o.Execution; copy.Private = false; o.Execution = &copy }},
		{"wrong-provider", func(o *ManagedSession) { o.ProviderKind = "unapproved-kind" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, owner, _ := drGraph(t)
			tx, err := f.c.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			current, err := managedLoad(tx, owner.ID)
			if err != nil {
				t.Fatal(err)
			}
			tc.change(&current)
			if err = managedSave(tx, current); err != nil {
				t.Fatal(err)
			}
			if err = tx.Commit(); err != nil {
				t.Fatal(err)
			}
			var sourceCalls atomic.Int64
			wire := fcpWire(t, constructors.Approvals(f.c, nil, nil, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) {
				sourceCalls.Add(1)
				return nil, ErrManagedUnavailable
			}))
			code, _ := managedLogsGet(t, wire.operator, "/v1/managed-sessions/"+owner.ID+"/logs")
			if code == 200 || sourceCalls.Load() != 0 || ingressCount(t, f.c, "ingress_transfers") != 0 {
				t.Fatal("contradictory metadata reached source", code, sourceCalls.Load())
			}
		})
	}
}

func ScenarioManagedLogsControllerShutdownJoinsOwnedProviderRead(t *testing.T, constructors HTTPConstructors) {
	f, owner, _ := drGraph(t)
	providerDone := make(chan struct{})
	provider := managedLogsProvider(t, owner, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(providerDone)
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"data\":\"owned before shutdown\",\"time\":1}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	wire := fcpWire(t, constructors.Approvals(f.c, nil, nil, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { return provider, nil }))
	response, err := wire.operator.HTTP.Get(wire.operator.URL + "/v1/managed-sessions/" + owner.ID + "/logs")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	line, err := bufio.NewReader(response.Body).ReadBytes('\n')
	if err != nil {
		t.Fatal(err)
	}
	var event ManagedLogEvent
	if err = json.Unmarshal(line, &event); err != nil || event.Type != "log" {
		t.Fatal(string(line), err)
	}
	done := make(chan error, 1)
	go func() { done <- f.c.Close() }()
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("root released before log I/O joined")
	}
	select {
	case <-providerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("provider connection remained owned after Close")
	}
}
