package kaggle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
)

type perryRemoteRoundTripper func(*http.Request) (*http.Response, error)

func (f perryRemoteRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type perryRemoteTimeout struct{}

func (perryRemoteTimeout) Error() string   { return "synthetic-private-cause-marker" }
func (perryRemoteTimeout) Timeout() bool   { return true }
func (perryRemoteTimeout) Temporary() bool { return true }

type perryRemoteFailedReader struct{ err error }

func (r perryRemoteFailedReader) Read([]byte) (int, error) { return 0, r.err }

type perryRemoteBody struct {
	io.Reader
	closeErr error
	closes   int
}

func (b *perryRemoteBody) Close() error { b.closes++; return b.closeErr }
func perryRemoteProvider(t *testing.T, transport http.RoundTripper) *CPUHTTP {
	t.Helper()
	_, input, source := cpuFixture(t)
	provider, err := NewCPUHTTP(CPUHTTPConfig{Endpoint: "https://api.invalid", Client: &http.Client{Transport: transport}, Authorize: func(*http.Request) error { return nil }, QualifiedInput: &input, Source: source, MaxSourceBytes: MaxPreparedSourceBytes, MaxOutputBytes: 1024, Owner: "owner", Slug: "planned-private", DownloadOrigins: []string{"https://download.invalid"}})
	if err != nil {
		t.Fatal("synthetic provider configuration failed")
	}
	return provider
}
func TestPerryDownloadTransportErrorIsPublicSafeAndKeepsOriginalCause(t *testing.T) {
	for _, kind := range []string{"timeout", "path-only", "cancel", "deadline", "mixed-fatal"} {
		t.Run(kind, func(t *testing.T) {
			marker := "synthetic-private-capability-marker"
			capability := url.URL{Scheme: "https", Host: "download.invalid", Path: "/" + marker, RawQuery: "access=" + marker}
			if kind == "path-only" {
				capability.RawQuery = ""
			}
			var cause error = perryRemoteTimeout{}
			fatal := errors.New("independent local failure")
			switch kind {
			case "cancel":
				cause = context.Canceled
			case "deadline":
				cause = context.DeadlineExceeded
			case "mixed-fatal":
				cause = errors.Join(cause, fatal)
			}
			original := &url.Error{Op: "Get", URL: capability.String(), Err: cause}
			provider := perryRemoteProvider(t, perryRemoteRoundTripper(func(request *http.Request) (*http.Response, error) {
				if request.Method == http.MethodPost {
					return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": []string{capability.String()}}, Body: io.NopCloser(strings.NewReader(""))}, nil
				}
				return nil, original
			}))
			_, err := provider.OpenOutput(context.Background(), Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}, "bundle.json")
			if err == nil || strings.Contains(err.Error(), marker) || strings.Contains(err.Error(), capability.Host) || strings.Contains(err.Error(), "access=") {
				t.Fatal("public download error exposed private transport details")
			}
			var logs bytes.Buffer
			log.New(&logs, "", 0).Print(err)
			if strings.Contains(logs.String(), marker) || strings.Contains(logs.String(), capability.Host) {
				t.Fatal("public transport log exposed capability details")
			}
			if !errors.Is(err, original) {
				t.Fatal("download wrapper lost original error identity")
			}
			var structured *url.Error
			if !errors.As(err, &structured) {
				t.Fatal("download wrapper lost structured transport cause")
			}
			if kind == "timeout" {
				var timeout net.Error
				if !errors.As(err, &timeout) || !timeout.Timeout() {
					t.Fatal("timeout semantics lost")
				}
			}
			if kind == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatal("cancellation semantics lost")
			}
			if kind == "deadline" && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("deadline semantics lost")
			}
			if kind == "mixed-fatal" && !errors.Is(err, fatal) {
				t.Fatal("independent joined failure lost")
			}
		})
	}
}
func TestPerryRemoteRPCIncompleteBodyHasNarrowOrigin(t *testing.T) {
	for _, kind := range []string{"clean-eof-truncation", "transport-short-body", "empty", "malformed-complete"} {
		t.Run(kind, func(t *testing.T) {
			body := `{"status":`
			if kind == "empty" {
				body = ""
			}
			if kind == "malformed-complete" {
				body = `{"status":]}`
			}
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if kind == "transport-short-body" {
					w.Header().Set("Content-Length", strconv.Itoa(len(body)+32))
				}
				w.Write([]byte(body))
			}))
			defer server.Close()
			_, input, source := cpuFixture(t)
			provider, err := NewCPUHTTP(cpuConfig(server, &input, source))
			if err != nil {
				t.Fatal("synthetic provider configuration failed")
			}
			_, err = provider.Status(context.Background(), Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true})
			var remote *CPUResponseReadError
			if kind == "malformed-complete" {
				var syntax *json.SyntaxError
				if err == nil || errors.As(err, &remote) || !errors.As(err, &syntax) {
					t.Fatal("semantic malformed JSON became transient remote read")
				}
				return
			}
			if !errors.As(err, &remote) || !(errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)) {
				t.Fatal("actual incomplete HTTP response lost narrow origin")
			}
		})
	}
}
func TestPerryRPCIndependentCloseFailureIsNotBodyReadOrigin(t *testing.T) {
	closeFailure := errors.New("independent response close failure")
	body := &perryRemoteBody{Reader: io.MultiReader(strings.NewReader(`{"status":`), perryRemoteFailedReader{io.ErrUnexpectedEOF}), closeErr: closeFailure}
	provider := perryRemoteProvider(t, perryRemoteRoundTripper(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: body}, nil
	}))
	_, err := provider.Status(context.Background(), Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true})
	var read *CPUResponseReadError
	var closeErr *CPUResponseCloseError
	if !errors.As(err, &read) || !errors.As(err, &closeErr) || !errors.Is(err, closeFailure) || !errors.Is(err, io.ErrUnexpectedEOF) || body.closes != 1 {
		t.Fatal("independent response cleanup was lost or conflated with remote read")
	}
}
func TestPerryInvalidLocalKernelTargetIsNotRemoteIncompleteResponse(t *testing.T) {
	provider := perryRemoteProvider(t, perryRemoteRoundTripper(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(""))}, nil
	}))
	err := provider.rpc(context.Background(), "GetKernel", struct{}{}, new(int))
	var remote *CPUResponseReadError
	if err == nil || errors.As(err, &remote) {
		t.Fatal("local decoder target invariant became remote EOF")
	}
}
