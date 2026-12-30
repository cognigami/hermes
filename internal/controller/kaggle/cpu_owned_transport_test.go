package kaggle

import (
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/textproto"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func cpuOwnedTestClient(t *testing.T, server *httptest.Server) *http.Client {
	t.Helper()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	client, closeClient, err := NewCPUHTTPClient(ca, 5*time.Second)
	if err != nil || client.Timeout != 5*time.Second {
		t.Fatal("owned synthetic client construction failed")
	}
	t.Cleanup(closeClient)
	return client
}

func TestCPUOwnedTransportPUTRealWireAndClientIdentity(t *testing.T) {
	private := errors.New("PRIVATE local callback failure")
	for _, kind := range []string{"owned-partial-status", "owned-invalid-status", "owned-EOF", "owned-short-headers", "plain", "replaced", "decorated", "decorated-join", "registered", "fake", "trace", "cancel-cause", "file-close"} {
		t.Run(kind, func(t *testing.T) {
			file, artifact := cpuPUTFile(t, "owned synthetic source")
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			var wireCalls, callbacks atomic.Int64
			wireDone := make(chan struct{})
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(wireDone)
				wireCalls.Add(1)
				if r.ProtoMajor != 1 || r.TLS == nil || r.TLS.Version != tls.VersionTLS13 || r.TLS.NegotiatedProtocol != "" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
					t.Error("owned client changed TLS/ALPN or unsigned PUT behavior")
				}
				read, err := io.Copy(io.Discard, r.Body)
				if err != nil || read != artifact.Size {
					t.Error("real transport did not consume the complete authorized source")
				}
				if kind == "trace" {
					w.WriteHeader(http.StatusEarlyHints)
					w.WriteHeader(http.StatusOK)
					return
				}
				if kind == "cancel-cause" {
					cancel(sql.ErrTxDone)
				}
				if kind == "file-close" {
					if err := file.Close(); err != nil {
						t.Error("synthetic early file close failed")
					}
				}
				conn, buffered, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error("synthetic HTTP1 connection ownership failed")
					return
				}
				defer conn.Close()
				wire := "HTTP/1.1"
				if kind == "owned-invalid-status" {
					wire = "HTTP/1.1 xyz synthetic\r\n\r\n"
				} else if kind == "owned-EOF" {
					wire = ""
				} else if kind == "owned-short-headers" {
					wire = "HTTP/1.1 200 OK\r\nX-Synthetic:"
				}
				_, _ = buffered.WriteString(wire)
				_ = buffered.Flush()
			}))
			server.EnableHTTP2 = true
			server.StartTLS()
			defer server.Close()
			client := cpuOwnedTestClient(t, server)
			var injected atomic.Int64
			switch kind {
			case "plain":
				client = cpuInputCommandClient(t, server)
			case "replaced":
				client.Transport = cpuInputCommandClient(t, server).Transport
			case "decorated", "decorated-join":
				base := client.Transport
				client.Transport = cpuInputRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					response, err := base.RoundTrip(r)
					if kind == "decorated-join" {
						err = errors.Join(err, private)
					}
					return response, err
				})
			case "registered", "fake":
				fake := cpuInputRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					injected.Add(1)
					_, _ = io.Copy(io.Discard, r.Body)
					_ = r.Body.Close()
					return nil, private
				})
				if kind == "registered" {
					standard := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13}}
					standard.RegisterProtocol("https", fake)
					t.Cleanup(standard.CloseIdleConnections)
					client.Transport = standard
				} else {
					client.Transport = fake
				}
			case "trace":
				ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{Got1xxResponse: func(int, textproto.MIMEHeader) error {
					callbacks.Add(1)
					return private
				}})
			}
			result, err := putCPUInputBlobOnce(ctx, client, server.URL+"/PRIVATE", server.URL, artifact, file)
			var qualified *CPUInputPUTTransportError
			wantOrigin := kind == "owned-partial-status" || kind == "owned-invalid-status"
			if err == nil || errors.As(err, &qualified) != wantOrigin || result.BytesRead != artifact.Size || result.SourceError || result.Status != 0 {
				t.Fatal("qualified PUT origin or complete-source/no-response boundary changed")
			}
			if kind == "owned-EOF" || kind == "owned-short-headers" {
				if !result.EOFQualified {
					t.Fatal("existing EOF qualification was rewritten")
				}
			} else if result.EOFQualified {
				t.Fatal("untyped or local failure was mislabeled EOF")
			}
			if kind == "registered" || kind == "fake" {
				if injected.Load() != 1 || wireCalls.Load() != 0 || !errors.Is(err, private) {
					t.Fatal("arbitrary callback boundary changed")
				}
			} else {
				select {
				case <-wireDone:
				case <-time.After(5 * time.Second):
					t.Fatal("owned wire fixture did not join")
				}
				if wireCalls.Load() != 1 {
					t.Fatal("transport retried a one-shot PUT")
				}
			}
			if kind == "trace" && (callbacks.Load() != 1 || !errors.Is(err, private) || ctx.Err() != nil) {
				t.Fatal("inherited local trace callback was stripped or lost")
			}
			if kind == "cancel-cause" && (!errors.Is(err, sql.ErrTxDone) || ctx.Err() != context.Canceled) {
				t.Fatal("local cancellation cause was converted to transport origin")
			}
			if kind == "file-close" && (!result.FileCloseError || !errors.Is(err, os.ErrClosed)) {
				t.Fatal("independent file cleanup failure was concealed")
			}
			if kind == "decorated-join" && !errors.Is(err, private) {
				t.Fatal("decorator's independent cause was lost")
			}
			if strings.Contains(err.Error(), "PRIVATE") || strings.Contains(err.Error(), server.URL) {
				t.Fatal("owned transport exposed a capability or cause")
			}
			if _, err := file.Stat(); !errors.Is(err, os.ErrClosed) {
				t.Fatal("owned file not released")
			}
			t.Logf("command_timeout_positive=true http1_tls13_alpn_empty=true source_complete=true qualified_origin=%t trace_calls=%d", wantOrigin, callbacks.Load())
		})
	}
}

func TestCPUOwnedTransportZeroSourceAndPrivateOriginNotOperational(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		conn, buffered, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error("synthetic connection ownership failed")
			return
		}
		defer conn.Close()
		_, _ = buffered.WriteString("HTTP/1.1")
		_ = buffered.Flush()
	}))
	defer server.Close()
	client := cpuOwnedTestClient(t, server)
	file, artifact := cpuPUTFile(t, "")
	result, err := putCPUInputBlobOnce(context.Background(), client, server.URL+"/PRIVATE", server.URL, artifact, file)
	var qualified *CPUInputPUTTransportError
	if err == nil || errors.As(err, &qualified) || result.EOFQualified || result.BytesRead != 0 {
		t.Fatal("zero-byte equality acquired a new transport qualification")
	}
	// A valid artifact's non-newline control character is rejected by the
	// standard transport's header preflight, before any remote operation.
	file, artifact = cpuPUTFile(t, "")
	artifact.MediaType = "application/\x01private"
	if artifact.Validate() != nil {
		t.Fatal("synthetic preflight control is not a valid original artifact")
	}
	before := requests.Load()
	result, err = putCPUInputBlobOnce(context.Background(), client, server.URL+"/PRIVATE", server.URL, artifact, file)
	if err == nil || errors.As(err, &qualified) || result.EOFQualified || requests.Load() != before {
		t.Fatal("zero-byte pre-dispatch validation acquired transport qualification")
	}
	// An unrelated direct request, even with a private test body, never becomes
	// the public operational origin without helper binding and cleanup proof.
	body := &cpuInputBody{source: strings.NewReader("bytes"), expected: 5}
	request, _ := http.NewRequest(http.MethodPut, server.URL+"/PRIVATE", body)
	request.ContentLength = 5
	request.Cancel = make(chan struct{}) // Explicit caller input, not Client's channel.
	_, err = client.Do(request)
	var intermediate *cpuOwnedTransportError
	if err == nil || !errors.As(err, &intermediate) || errors.As(err, &qualified) {
		t.Fatal("intermediate standard operation acquired global operational meaning")
	}
	body = &cpuInputBody{source: strings.NewReader("bytes"), expected: 5}
	request, _ = http.NewRequest(http.MethodPut, server.URL+"/PRIVATE", body)
	request.ContentLength = 5
	var getBodyCalls atomic.Int64
	request.GetBody = func() (io.ReadCloser, error) {
		getBodyCalls.Add(1)
		return nil, sql.ErrTxDone
	}
	_, err = client.Do(request)
	if err == nil || errors.As(err, &intermediate) || errors.As(err, &qualified) || getBodyCalls.Load() != 0 {
		t.Fatal("caller GetBody hook was admitted to a bound owned PUT")
	}
}

func TestCPUOwnedTransportConstructorAndExactBranchBinding(t *testing.T) {
	for _, timeout := range []time.Duration{0, -time.Second} {
		if client, closeClient, err := NewCPUHTTPClient([]byte("invalid roots"), timeout); err == nil || client != nil || closeClient != nil {
			t.Fatal("invalid timeout constructed a qualified client")
		}
	}
	if _, _, err := NewCPUHTTPClient([]byte("invalid roots"), time.Second); err == nil {
		t.Fatal("invalid roots constructed a qualified client")
	}
	transport := &cpuOwnedTransport{}
	body := &cpuInputBody{expected: 5, read: 5}
	origin := &cpuOwnedTransportError{transport: transport, body: body, cause: errors.New("private cause")}
	// Exact pointer and branch checks are intentionally narrow. No graph
	// rewriting or buried errors.As match may attest an arbitrary client.
	client := &http.Client{Transport: transport}
	wrapped := &url.Error{Err: origin}
	ctx, cancel := context.WithCancelCause(context.Background())
	if !cpuOwnedPUTFailure(ctx, wrapped, client, body) || cpuOwnedPUTFailure(ctx, errors.Join(wrapped, sql.ErrTxDone), client, body) || cpuOwnedPUTFailure(ctx, wrapped, client, &cpuInputBody{}) {
		t.Fatal("private origin escaped exact body/branch binding")
	}
	cancel(sql.ErrTxDone)
	if cpuOwnedPUTFailure(ctx, wrapped, client, body) {
		t.Fatal("cancellation after the inner marker survived promotion recheck")
	}
	traced := httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{})
	if cpuOwnedPUTFailure(traced, wrapped, client, body) {
		t.Fatal("traced context survived promotion recheck")
	}
	body.read = 4
	if cpuOwnedPUTFailure(context.Background(), wrapped, client, body) {
		t.Fatal("partial source survived promotion recheck")
	}
	// Exercise the real source guard's final-byte/error rule, not just a flag.
	guard := &cpuInputBody{expected: 5, source: &cpuInputFinalErrorReader{data: []byte("bytes"), err: sql.ErrTxDone}}
	_, _ = io.Copy(io.Discard, guard)
	origin.body = guard
	if guard.bytesRead() != 5 || !errors.Is(guard.sourceError(), sql.ErrTxDone) || cpuOwnedPUTFailure(context.Background(), wrapped, client, guard) {
		t.Fatal("final-byte local source error survived promotion recheck")
	}
	origin.body = body
	body.read = 5
	client.Transport = cpuInputRoundTripFunc(func(*http.Request) (*http.Response, error) { return nil, wrapped })
	if cpuOwnedPUTFailure(context.Background(), wrapped, client, body) {
		t.Fatal("replaced transport retained qualification from a buried marker")
	}
}
