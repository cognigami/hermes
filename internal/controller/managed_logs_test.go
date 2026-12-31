package controller

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"hermes/internal/controllerclient"
)

func managedLogsProvider(t *testing.T, owner ManagedSession, handler http.Handler) *kaggle.CPUHTTP {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	p, err := kaggle.NewCPUHTTP(kaggle.CPUHTTPConfig{Endpoint: server.URL, Client: server.Client(), Authorize: func(*http.Request) error { return nil }, Owner: owner.Execution.Owner, Slug: owner.Execution.Slug, KnownExecution: owner.Execution, MaxSourceBytes: kaggle.MaxPreparedSourceBytes, MaxOutputBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	return p
}
func managedLogsGet(t *testing.T, client *controllerclient.Client, path string) (int, []byte) {
	t.Helper()
	response, err := client.HTTP.Get(client.URL + path)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, MaxManagedLogBytes+1))
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, body
}
func managedLogsEvents(t *testing.T, body []byte) []ManagedLogEvent {
	t.Helper()
	scanner := bufio.NewScanner(strings.NewReader(string(body)))
	scanner.Buffer(make([]byte, 4096), MaxManagedLogRecordBytes+1)
	var events []ManagedLogEvent
	for scanner.Scan() {
		var event ManagedLogEvent
		if err := contracts.Decode(strings.NewReader(scanner.Text()), &event); err != nil {
			t.Fatal(err)
		}
		if err := event.Validate(); err != nil {
			t.Fatal(err)
		}
		events = append(events, event)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return events
}

func TestManagedLogsEventValidationIsSingleWireContract(t *testing.T) {
	good := []ManagedLogEvent{
		{SchemaVersion: 1, OwnerID: "owner", Type: "log", Log: &kaggle.CPULogEntry{Data: "private <>& data", StreamName: "stdout", Time: json.RawMessage(`{"opaque":1}`)}},
		{SchemaVersion: 1, OwnerID: "owner", Type: "end", Reason: "end_of_log"},
		{SchemaVersion: 1, OwnerID: "owner", Type: "end", Reason: "eof"},
		{SchemaVersion: 1, OwnerID: "owner", Type: "end", Reason: "byte_limit"},
		{SchemaVersion: 1, OwnerID: "owner", Type: "end", Reason: "time_limit"},
		{SchemaVersion: 1, OwnerID: "owner", Type: "error", Reason: "provider_error", HTTPStatus: 429},
		{SchemaVersion: 1, OwnerID: "owner", Type: "error", Reason: "protocol_error"},
	}
	for _, e := range good {
		if err := e.Validate(); err != nil {
			t.Fatal(err)
		}
	}
	for _, mutate := range []func(*ManagedLogEvent){
		func(e *ManagedLogEvent) { e.SchemaVersion = 2 }, func(e *ManagedLogEvent) { e.OwnerID = "x/y" },
		func(e *ManagedLogEvent) { e.Type = "untrusted" }, func(e *ManagedLogEvent) { e.Reason = "private response" },
		func(e *ManagedLogEvent) { e.HTTPStatus = 200 }, func(e *ManagedLogEvent) { e.Log = nil },
		func(e *ManagedLogEvent) {
			e.Log = &kaggle.CPULogEntry{Data: strings.Repeat("<", MaxManagedLogRecordBytes/2)}
		},
		func(e *ManagedLogEvent) { e.Log = &kaggle.CPULogEntry{Time: json.RawMessage(`bad`)} },
	} {
		e := good[0]
		mutate(&e)
		if e.Validate() == nil {
			t.Fatal("invalid log event accepted", e.Type)
		}
	}
	for _, e := range []ManagedLogEvent{{SchemaVersion: 1, OwnerID: "owner", Type: "end", Reason: "complete"}, {SchemaVersion: 1, OwnerID: "owner", Type: "error", Reason: "source body"}, {SchemaVersion: 1, OwnerID: "owner", Type: "error", Reason: "provider_error", HTTPStatus: 999}, {SchemaVersion: 1, OwnerID: "owner", Type: "end", Reason: "eof", Log: &kaggle.CPULogEntry{}}} {
		if e.Validate() == nil {
			t.Fatal("invalid terminal accepted")
		}
	}
}

func ScenarioManagedLogsMTLSExactReadPreservesOriginalState(t *testing.T, constructors HTTPConstructors) {
	f, owner, _ := drGraph(t)
	ctx := context.Background()
	before, err := f.c.ManagedSession(ctx, owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	var opens, calls atomic.Int64
	f.c.store.TestObserveOpen = func(string) { opens.Add(1) }
	provider := managedLogsProvider(t, owner, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/kernels.KernelsApiService/GetKernelSessionLogsStream" {
			t.Error("extra provider operation")
		}
		var request map[string]any
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		if request["kernelSlug"] != owner.Execution.Slug || request["versionLabel"] != "v7" {
			t.Error("wrong exact execution", request)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"data\":\"unit observed\",\"stream_name\":\"stdout\",\"time\":1}\n\ndata: END_OF_LOG\n\n")
	}))
	wire := fcpWire(t, constructors.Approvals(f.c, nil, nil, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) {
		if n := ingressCount(t, f.c, "ingress_transfers"); n != 1 {
			t.Errorf("missing admitted transfer hold: %d", n)
		}
		return provider, nil
	}))
	code, body := managedLogsGet(t, wire.operator, "/v1/managed-sessions/"+owner.ID+"/logs")
	if code != 200 {
		t.Fatal(code, string(body))
	}
	events := managedLogsEvents(t, body)
	if len(events) != 2 || events[0].Type != "log" || events[1].Type != "end" || events[1].Reason != "end_of_log" || events[0].OwnerID != owner.ID {
		t.Fatal(events)
	}
	after, err := f.c.ManagedSession(ctx, owner.ID)
	if err != nil || string(encoded(before)) != string(encoded(after)) || opens.Load() != 0 || calls.Load() != 1 || ingressCount(t, f.c, "ingress_transfers") != 0 {
		t.Fatal("logs mutated owner/source/lifetime", err, opens.Load(), calls.Load())
	}
	if ingressCount(t, f.c, "owners") != 1 || ingressCount(t, f.c, "candidates") != 0 || ingressCount(t, f.c, "acceptances") != 0 {
		t.Fatal("logs mutated member/scientific authority")
	}
}

func ScenarioManagedLogsGuardsAndTwoArgumentCompatibility(t *testing.T, constructors HTTPConstructors) {
	f, owner, _ := drGraph(t)
	var callbacks atomic.Int64
	source := func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) {
		callbacks.Add(1)
		return nil, ErrManagedUnavailable
	}
	wire := fcpWire(t, constructors.Approvals(f.c, nil, nil, source))
	path := "/v1/managed-sessions/" + owner.ID + "/logs"
	code, _ := managedLogsGet(t, wire.generatedWorker, path)
	if code != 403 || callbacks.Load() != 0 {
		t.Fatal("worker got logs", code)
	}
	code, _ = managedLogsGet(t, wire.operator, "/v1/managed-sessions/nested/owner/logs")
	if code != 400 || callbacks.Load() != 0 {
		t.Fatal(code)
	}
	response, err := wire.operator.HTTP.Post(wire.operator.URL+path, "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 405 || callbacks.Load() != 0 {
		t.Fatal(response.StatusCode)
	}
	plain := fcpWire(t, constructors.Approvals(f.c, nil, nil))
	code, _ = managedLogsGet(t, plain.operator, path)
	if code != 503 {
		t.Fatal("unconfigured logs called source", code)
	}
	code, _ = managedLogsGet(t, plain.operator, "/v1/managed-sessions/"+owner.ID)
	if code != 200 {
		t.Fatal("two-argument status compatibility", code)
	}
	// Synthetic metadata contradiction: a hint never authorizes a log query.
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	current, err := managedLoad(tx, owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	current.CandidateExecution = current.Execution
	current.Execution = nil
	if err = managedSave(tx, current); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	code, _ = managedLogsGet(t, wire.operator, path)
	if code != 503 || callbacks.Load() != 0 || ingressCount(t, f.c, "ingress_transfers") != 0 {
		t.Fatal("hint was used", code, callbacks.Load())
	}
}

func ScenarioManagedLogsOptionalSourceMultiplicityIsProgrammingError(t *testing.T, constructors HTTPConstructors) {
	f := fcNew(t)
	defer func() {
		if recover() == nil {
			t.Fatal("multiple callbacks accepted")
		}
	}()
	constructors.Approvals(f.c, nil, nil, nil, nil)
}

func ScenarioManagedLogsBoundsAndSafeErrorsAreExplicitTerminalEvents(t *testing.T, constructors HTTPConstructors) {
	for _, tc := range []struct {
		name, media, body    string
		status               int
		wantType, wantReason string
	}{
		{"escaped-entry", "application/json", "[{\"data\":\"" + strings.Repeat("<", 12000) + "\",\"time\":1}]", 200, "end", "byte_limit"},
		{"total-output", "application/json", "[" + strings.TrimSuffix(strings.Repeat(`{"data":"`+strings.Repeat("x", 4096)+`","time":1},`, 300), ",") + "]", 200, "end", "byte_limit"},
		{"protocol", "text/html", "https://bad/credential-capability", 200, "error", "protocol_error"},
		{"remote", "application/json", "https://bad/credential-capability", 429, "error", "provider_error"},
		{"empty", "application/json", "[]", 200, "end", "eof"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, owner, _ := drGraph(t)
			provider := managedLogsProvider(t, owner, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", tc.media)
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			wire := fcpWire(t, constructors.Approvals(f.c, nil, nil, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { return provider, nil }))
			code, body := managedLogsGet(t, wire.operator, "/v1/managed-sessions/"+owner.ID+"/logs")
			if code != 200 || len(body) > MaxManagedLogBytes || strings.Contains(string(body), "credential-capability") {
				t.Fatal(code, len(body))
			}
			events := managedLogsEvents(t, body)
			if len(events) == 0 {
				t.Fatal("missing explicit terminal")
			}
			last := events[len(events)-1]
			if last.Type != tc.wantType || last.Reason != tc.wantReason {
				t.Fatal(last)
			}
			if tc.status == 429 && last.HTTPStatus != 429 {
				t.Fatal(last)
			}
			if ingressCount(t, f.c, "ingress_transfers") != 0 {
				t.Fatal("transfer leaked")
			}
		})
	}
}

type managedLogsSlowWriter struct {
	header           http.Header
	started, unblock chan struct{}
	start, stop      sync.Once
}

func (w *managedLogsSlowWriter) Header() http.Header { return w.header }
func (w *managedLogsSlowWriter) WriteHeader(int)     {}
func (w *managedLogsSlowWriter) Write([]byte) (int, error) {
	w.start.Do(func() { close(w.started) })
	<-w.unblock
	return 0, context.Canceled
}
func (w *managedLogsSlowWriter) Flush() {}
func (w *managedLogsSlowWriter) SetWriteDeadline(deadline time.Time) error {
	if !deadline.After(time.Now()) {
		w.stop.Do(func() { close(w.unblock) })
	}
	return nil
}

func ScenarioManagedLogsSlowClientCancellationJoinsProviderAndReleasesHold(t *testing.T, constructors HTTPConstructors) {
	f, owner, _ := drGraph(t)
	providerDone := make(chan struct{})
	provider := managedLogsProvider(t, owner, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(providerDone)
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"data\":\"held\",\"time\":1}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	handler := constructors.Approvals(f.c, nil, nil, func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { return provider, nil })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	request := httptest.NewRequest("GET", "https://localhost/v1/managed-sessions/"+owner.ID+"/logs", nil).WithContext(ctx)
	cert := &x509.Certificate{}
	cert.Subject.CommonName = "operator"
	request.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{cert}}, PeerCertificates: []*x509.Certificate{cert}}
	writer := &managedLogsSlowWriter{header: make(http.Header), started: make(chan struct{}), unblock: make(chan struct{})}
	done := make(chan struct{})
	go func() { defer close(done); handler.ServeHTTP(writer, request) }()
	select {
	case <-writer.started:
	case <-time.After(2 * time.Second):
		t.Fatal("client did not block on owned write")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("slow client blocked cancellation")
	}
	select {
	case <-providerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("provider not joined/closed")
	}
	if ingressCount(t, f.c, "ingress_transfers") != 0 {
		t.Fatal("hold leaked after cancelled write")
	}
}

func TestManagedLogsDeadlineClassifierCannotHideIndependentClose(t *testing.T) {
	if !ManagedLogOnlyDeadline(context.DeadlineExceeded) || ManagedLogOnlyDeadline(errors.Join(context.DeadlineExceeded, errors.New("close fatal"))) || ManagedLogOnlyDeadline(context.Canceled) {
		t.Fatal("deadline classification erased independent origin")
	}
}
