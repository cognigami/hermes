package kaggle

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"time"
)

// NewCPUHTTPClient owns the command's standard transport profile. Neither its
// mutable transport/TLS configuration nor arbitrary callback configuration is
// exposed. Other explicitly supplied CPUHTTPConfig.Client implementations retain
// their existing conservative error policy. Replacing/decorating Transport loses
// this construction proof, even when a decorator forwards an old origin error.
func NewCPUHTTPClient(caPEM []byte, timeout time.Duration) (*http.Client, func(), error) {
	if timeout <= 0 {
		return nil, nil, errors.New("positive CPU HTTP timeout required")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, nil, errors.New("invalid CPU service CA roots")
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}}
	owned := &cpuOwnedTransport{standard: transport}
	return &http.Client{Transport: owned, Timeout: timeout}, transport.CloseIdleConnections, nil
}

type cpuOwnedTransport struct{ standard *http.Transport }

// This PRIVATE intermediate origin is not an operational classifier. Only the
// PUT owner may promote it after independently joining source/file cleanup.
// Exact body and transport pointers bind it to that invocation, not a client
// boolean, a detached error, or an arbitrary error supplied by another RT.
type cpuOwnedTransportError struct {
	transport *cpuOwnedTransport
	body      *cpuInputBody
	cause     error
}

func (e *cpuOwnedTransportError) Error() string { return "CPU owned transport operation failed" }
func (e *cpuOwnedTransportError) Unwrap() error { return e.cause }

func (t *cpuOwnedTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	body, ownedBody := request.Body.(*cpuInputBody)
	eligible := ownedBody && body.expected > 0 && request.ContentLength == body.expected &&
		request.Method == http.MethodPut && request.URL.Scheme == "https" && request.GetBody == nil &&
		request.Context().Err() == nil && httptrace.ContextClientTrace(request.Context()) == nil
	// The helper binds Cancel=nil before Do. A timed http.Client may itself
	// add its legacy cancellation channel for this opaque RT; that is not an
	// application callback. Keep the configured client timeout unchanged.
	response, err := t.standard.RoundTrip(request)
	if eligible && response == nil && err != nil && request.Context().Err() == nil && httptrace.ContextClientTrace(request.Context()) == nil {
		return nil, &cpuOwnedTransportError{transport: t, body: body, cause: err}
	}
	return response, err
}

// Client.Do supplies the documented URL wrapper. Accept precisely that single
// owned branch, not an errors.As match buried in a join with an unknown sibling.
func cpuOwnedPUTFailure(ctx context.Context, err error, client *http.Client, body *cpuInputBody) bool {
	if body == nil || body.expected <= 0 || body.bytesRead() != body.expected || body.sourceError() != nil || ctx.Err() != nil || httptrace.ContextClientTrace(ctx) != nil {
		return false
	}
	transport, ok := client.Transport.(*cpuOwnedTransport)
	if !ok {
		return false
	}
	wrapped, ok := err.(*url.Error)
	if !ok {
		return false
	}
	origin, ok := wrapped.Err.(*cpuOwnedTransportError)
	return ok && origin.transport == transport && origin.body == body
}
