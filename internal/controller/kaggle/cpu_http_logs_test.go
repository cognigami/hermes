package kaggle

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
)

type cpuLogsRoundTrip func(*http.Request) (*http.Response, error)

func (f cpuLogsRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type cpuLogsBody struct {
	io.Reader
	closes   atomic.Int32
	closeErr error
}

func (b *cpuLogsBody) Close() error { b.closes.Add(1); return b.closeErr }

type cpuLogsByteReader struct{ io.Reader }

func (r cpuLogsByteReader) Read(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1]
	}
	return r.Reader.Read(p)
}

func cpuLogsProvider(t *testing.T, body io.ReadCloser, media string, status int, observe func(*http.Request)) *CPUHTTP {
	t.Helper()
	_, input, source := cpuFixture(t)
	cfg := CPUHTTPConfig{Endpoint: "https://logs.example", Client: &http.Client{Transport: cpuLogsRoundTrip(func(r *http.Request) (*http.Response, error) {
		if observe != nil {
			observe(r)
		}
		return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{media}}, Body: body}, nil
	})}, Authorize: func(r *http.Request) error { r.Header.Set("Authorization", "Bearer synthetic"); return nil }, QualifiedInput: &input, Source: source, MaxSourceBytes: MaxPreparedSourceBytes, MaxOutputBytes: 1 << 20, Owner: "owner", Slug: "planned-private"}
	p, err := NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return p
}
func cpuLogsRef() Ref { return Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true} }

func TestCPUHTTPLogsFormatsExactRequestAndSentinel(t *testing.T) {
	for _, tc := range []struct {
		name, media, body, end string
		count                  int
	}{
		{"fragmented-multiline", "text/event-stream; charset=utf-8", ": keepalive\r\nevent: message\r\ndata: {\"data\":\"hello\",\"stream_name\":\"stdout\",\r\ndata: \"time\":12.5}\r\n\r\ndata: END_OF_LOG\n\n", "end_of_log", 1},
		{"persisted", "application/json", `[{"data":"one","stream_name":"stdout","time":1},{"data":"two","stream_name":"stderr","time":{"opaque":2}}]`, "eof", 2},
		{"empty", "application/json", "[]", "eof", 0},
		{"comments", "text/event-stream", ": ping\n\n", "eof", 0},
		{"utf8-bom", "text/event-stream", "\xef\xbb\xbfdata: {\"data\":\"bom log\",\"time\":1}\n\n", "eof", 1},
		{"quoted-sentinel", "text/event-stream", "data: \"END_OF_LOG\"\n\n", "end_of_log", 0},
		{"event-sentinel", "text/event-stream", "event: END_OF_LOG\n\n", "end_of_log", 0},
		{"log-text-not-sentinel", "text/event-stream", "data: {\"data\":\"END_OF_LOG\",\"stream_name\":\"stdout\",\"time\":null}\n\n", "eof", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &cpuLogsBody{Reader: cpuLogsByteReader{strings.NewReader(tc.body)}}
			calls := 0
			p := cpuLogsProvider(t, body, tc.media, 200, func(r *http.Request) {
				calls++
				if r.Method != "POST" || r.URL.Path != "/v1/kernels.KernelsApiService/GetKernelSessionLogsStream" || r.Header.Get("Authorization") != "Bearer synthetic" {
					t.Error("incorrect log operation")
				}
				var wire map[string]any
				if err := json.NewDecoder(r.Body).Decode(&wire); err != nil {
					t.Error(err)
				}
				if len(wire) != 4 || wire["userName"] != "owner" || wire["kernelSlug"] != "planned-private" || wire["versionLabel"] != "v7" || wire["waitForLogsUrlSeconds"] != float64(30) {
					t.Error("not exact owner/version request", wire)
				}
			})
			var entries []CPULogEntry
			end, err := p.ReadLogs(context.Background(), cpuLogsRef(), func(e CPULogEntry) error { entries = append(entries, e); return nil })
			if err != nil || end != tc.end || len(entries) != tc.count || calls != 1 || body.closes.Load() != 1 {
				t.Fatal(end, err, len(entries), calls, body.closes.Load())
			}
		})
	}
}

func TestCPUHTTPLogsRejectMalformedAndOversizedContent(t *testing.T) {
	for _, tc := range []struct{ name, media, body string }{
		{"mime", "text/html", "credential-bearing response must not escape"},
		{"json-object", "application/json", `{"data":"x"}`},
		{"json-null", "application/json", "null"},
		{"array-null", "application/json", "[null]"},
		{"duplicate-field", "application/json", `[{"data":"a","data":"b"}]`},
		{"wrong-data-type", "application/json", `[{"data":12}]`},
		{"unknown-field", "application/json", `[{"data":"a","private":"https://bad/capability-secret"}]`},
		{"trailing", "application/json", "[] {}"},
		{"array-entry-bound", "application/json", "[{\"data\":\"" + strings.Repeat("a", contracts.MaxMessageBytes) + "\"}]"},
		{"sse-line-bound", "text/event-stream", "data: " + strings.Repeat("a", contracts.MaxMessageBytes) + "\n\n"},
		{"sse-frame-bound", "text/event-stream", strings.Repeat(": "+strings.Repeat("a", 1020)+"\n", 65) + "\n"},
		{"invalid-utf8", "text/event-stream", "data: {\"data\":\"\xff\"}\n\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &cpuLogsBody{Reader: strings.NewReader(tc.body)}
			p := cpuLogsProvider(t, body, tc.media, 200, nil)
			_, err := p.ReadLogs(context.Background(), cpuLogsRef(), func(CPULogEntry) error { t.Error("invalid record emitted"); return nil })
			var protocol *CPULogProtocolError
			if !errors.As(err, &protocol) || strings.Contains(err.Error(), "capability-secret") || body.closes.Load() != 1 {
				t.Fatal("unsafe/unclassified invalid log", err, body.closes.Load())
			}
		})
	}
}

func TestCPUHTTPLogsRawBoundAndCloseErrorAreDistinct(t *testing.T) {
	for _, closeFailure := range []bool{false, true} {
		t.Run(map[bool]string{false: "limit", true: "limit-close-fatal"}[closeFailure], func(t *testing.T) {
			fatal := errors.New("https://bad/private-capability")
			body := &cpuLogsBody{Reader: strings.NewReader(strings.Repeat(": ping\n\n", contracts.MaxMetadataBytes))}
			if closeFailure {
				body.closeErr = fatal
			}
			p := cpuLogsProvider(t, body, "text/event-stream", 200, nil)
			end, err := p.ReadLogs(context.Background(), cpuLogsRef(), func(CPULogEntry) error { return nil })
			if end != "byte_limit" || body.closes.Load() != 1 {
				t.Fatal(end, err)
			}
			if closeFailure {
				var marked *CPUResponseCloseError
				if !errors.Is(err, fatal) || !errors.As(err, &marked) || strings.Contains(err.Error(), "private-capability") {
					t.Fatal(err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

type cpuLogsReadFailure struct{ cause error }

func (r cpuLogsReadFailure) Read([]byte) (int, error) { return 0, r.cause }
func TestCPUHTTPLogsErrorOriginsAndSingleRequest(t *testing.T) {
	readFatal, closeFatal, emitFatal := errors.New("read-fatal"), errors.New("close-fatal"), errors.New("emit-fatal")
	for _, tc := range []struct {
		name              string
		reader            io.Reader
		status            int
		closeErr, emitErr error
		want              error
	}{
		{"read", cpuLogsReadFailure{readFatal}, 200, nil, nil, readFatal},
		{"empty-json", strings.NewReader(""), 200, nil, nil, io.ErrUnexpectedEOF},
		{"missing-next-entry", strings.NewReader(`[{},`), 200, nil, nil, io.ErrUnexpectedEOF},
		{"truncated", strings.NewReader(`[{"data":"unfinished`), 200, nil, nil, io.ErrUnexpectedEOF},
		{"sse-truncated", strings.NewReader("data: {\"data\":\"x\"}\n"), 200, nil, nil, io.ErrUnexpectedEOF},
		{"close", strings.NewReader("[]"), 200, closeFatal, nil, closeFatal},
		{"emit", strings.NewReader(`[{"data":"x"}]`), 200, nil, emitFatal, emitFatal},
		{"emit-close", strings.NewReader(`[{"data":"x"}]`), 200, closeFatal, emitFatal, emitFatal},
		{"429-close", strings.NewReader("private body"), 429, closeFatal, nil, closeFatal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &cpuLogsBody{Reader: tc.reader, closeErr: tc.closeErr}
			calls := 0
			p := cpuLogsProvider(t, body, "application/json", tc.status, func(*http.Request) { calls++ })
			if strings.HasPrefix(tc.name, "sse-") {
				p = cpuLogsProvider(t, body, "text/event-stream", tc.status, func(*http.Request) { calls++ })
			}
			_, err := p.ReadLogs(context.Background(), cpuLogsRef(), func(CPULogEntry) error { return tc.emitErr })
			if !errors.Is(err, tc.want) || calls != 1 || body.closes.Load() != 1 {
				t.Fatal(err, calls, body.closes.Load())
			}
			if tc.name == "emit-close" && !errors.Is(err, closeFatal) {
				t.Fatal("lost close failure", err)
			}
			if tc.status == 429 {
				var remote *CPUHTTPError
				if !errors.As(err, &remote) || remote.Status != 429 {
					t.Fatal(err)
				}
			}
		})
	}
}

type cpuLogsHeldBody struct {
	started, closed, returned chan struct{}
	once                      sync.Once
	closeErr                  error
}

func (b *cpuLogsHeldBody) Read([]byte) (int, error) {
	b.once.Do(func() { close(b.started) })
	<-b.closed
	select {
	case <-b.returned:
	default:
		close(b.returned)
	}
	return 0, io.EOF
}
func (b *cpuLogsHeldBody) Close() error {
	select {
	case <-b.closed:
	default:
		close(b.closed)
	}
	return b.closeErr
}
func TestCPUHTTPLogsCancellationClosesAndJoins(t *testing.T) {
	closeFatal := errors.New("synthetic-close-fatal")
	for _, fatal := range []error{nil, closeFatal} {
		body := &cpuLogsHeldBody{started: make(chan struct{}), closed: make(chan struct{}), returned: make(chan struct{}), closeErr: fatal}
		p := cpuLogsProvider(t, body, "text/event-stream", 200, nil)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { _, err := p.ReadLogs(ctx, cpuLogsRef(), func(CPULogEntry) error { return nil }); done <- err }()
		select {
		case <-body.started:
		case <-time.After(time.Second):
			t.Fatal("read not owned")
		}
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) || fatal != nil && !errors.Is(err, fatal) {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("cancel did not join")
		}
		select {
		case <-body.returned:
		default:
			t.Fatal("returned before owned read")
		}
	}
}

func TestCPUHTTPLogsForeignReferenceMakesNoRequest(t *testing.T) {
	body := &cpuLogsBody{Reader: strings.NewReader("[]")}
	calls := 0
	p := cpuLogsProvider(t, body, "application/json", 200, func(*http.Request) { calls++ })
	ref := cpuLogsRef()
	ref.Version = 0
	if _, err := p.ReadLogs(context.Background(), ref, func(CPULogEntry) error { return nil }); err == nil {
		t.Fatal("bad ref accepted")
	}
	ref = cpuLogsRef()
	ref.Owner = "foreign"
	if _, err := p.ReadLogs(context.Background(), ref, func(CPULogEntry) error { return nil }); err == nil || calls != 0 {
		t.Fatal("foreign lookup", err, calls)
	}
}
