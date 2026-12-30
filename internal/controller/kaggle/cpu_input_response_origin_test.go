package kaggle

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
)

// Match the command's explicit TLS configuration, rather than inheriting the
// httptest client's HTTP/2 configuration or disabling certificate verification.
func cpuInputCommandClient(t *testing.T, server *httptest.Server) *http.Client {
	t.Helper()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}}
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport, Timeout: 5 * time.Second}
}

func TestCPUInputHTTPResponseReadOrigin(t *testing.T) {
	manifest, checkpoint := cpuDatasetWireFixture(t)
	calls := []struct {
		name string
		call func(context.Context, *CPUHTTP) error
	}{
		{"start", func(ctx context.Context, p *CPUHTTP) error {
			return cpuInputHTTPCall(ctx, p, "blob", manifest, checkpoint)
		}},
		{"create", func(ctx context.Context, p *CPUHTTP) error {
			return cpuInputHTTPCall(ctx, p, "create", manifest, checkpoint)
		}},
	}
	for _, operation := range cpuInspectionOperations() {
		calls = append(calls, struct {
			name string
			call func(context.Context, *CPUHTTP) error
		}{operation.method, func(ctx context.Context, p *CPUHTTP) error {
			_, err := operation.call(ctx, p)
			return err
		}})
	}
	for _, call := range calls {
		for _, mode := range []string{"empty", "short-body", "malformed", "oversized"} {
			t.Run(call.name+"/"+mode, func(t *testing.T) {
				var requests atomic.Int64
				server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					requests.Add(1)
					if r.ProtoMajor != 1 || r.TLS == nil || r.TLS.Version != tls.VersionTLS13 || r.TLS.NegotiatedProtocol != "" {
						t.Error("command-equivalent transport unexpectedly negotiated another protocol")
					}
					_, _ = io.Copy(io.Discard, r.Body)
					switch mode {
					case "empty":
						w.WriteHeader(http.StatusOK)
					case "short-body":
						w.Header().Set("Content-Length", "64")
						_, _ = io.WriteString(w, `{"status":`)
					case "malformed":
						_, _ = io.WriteString(w, `{"status":]}`)
					case "oversized":
						w.Header().Set("Content-Length", strconv.Itoa(contracts.MaxMetadataBytes+1))
						_, _ = io.WriteString(w, strings.Repeat(" ", contracts.MaxMetadataBytes+1))
					}
				}))
				// Offer HTTP/2 as a control: the real command's custom transport
				// must still retain its existing negotiation configuration.
				server.EnableHTTP2 = true
				server.StartTLS()
				defer server.Close()
				cfg := cpuConfig(server, nil, PreparedSource{})
				cfg.Client = cpuInputCommandClient(t, server)
				p, err := NewCPUHTTP(cfg)
				if err != nil {
					t.Fatal("synthetic provider configuration failed")
				}
				err = call.call(context.Background(), p)
				var remote *CPUResponseReadError
				wantRemote := mode == "empty" || mode == "short-body"
				if err == nil || requests.Load() != 1 || errors.As(err, &remote) != wantRemote {
					t.Fatal("response origin or single-attempt contract changed")
				}
				if wantRemote && !(errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)) {
					t.Fatal("incomplete representation lost EOF identity")
				}
				if strings.Contains(err.Error(), server.URL) {
					t.Fatal("response failure exposed an origin")
				}
			})
		}
	}
}

func TestCPUInputHTTPResponseOriginPreservesUnknownReadAndCloseSiblings(t *testing.T) {
	manifest, checkpoint := cpuDatasetWireFixture(t)
	unknown := errors.New("PRIVATE synthetic reader failure")
	for _, operation := range []string{"blob", "create"} {
		for _, cleanup := range []struct {
			name  string
			cause error
		}{{"EOF", io.EOF}, {"canceled", context.Canceled}, {"unknown", unknown}} {
			t.Run(operation+"/"+cleanup.name, func(t *testing.T) {
				closeCause := cleanup.cause
				var closes atomic.Int64
				_, input, source := cpuFixture(t)
				client := &http.Client{Transport: cpuInputRoundTripFunc(func(*http.Request) (*http.Response, error) {
					return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: cpuInspectionBody{
						Reader: cpuInputErrorReader{err: errors.Join(io.ErrUnexpectedEOF, unknown)}, closed: &closes, closeErr: closeCause,
					}}, nil
				})}
				p, err := NewCPUHTTP(CPUHTTPConfig{Endpoint: "https://synthetic.invalid", Client: client, Authorize: func(*http.Request) error { return nil }, QualifiedInput: &input, Source: source, MaxSourceBytes: MaxPreparedSourceBytes, MaxOutputBytes: 1 << 20, Owner: "owner", Slug: "planned-private"})
				if err != nil {
					t.Fatal("synthetic provider configuration failed")
				}
				err = cpuInputHTTPCall(context.Background(), p, operation, manifest, checkpoint)
				var read *CPUResponseReadError
				var local *CPUInputLocalError
				if !errors.As(err, &read) || !errors.As(err, &local) || !errors.Is(err, unknown) || !errors.Is(err, closeCause) || closes.Load() != 1 {
					t.Fatal("remote read marker lost an independent unknown/cleanup cause")
				}
				if strings.Contains(err.Error(), "PRIVATE") {
					t.Fatal("response origin wrapper exposed a private cause")
				}
			})
		}
	}
}
