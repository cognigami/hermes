package controllerclient

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"hermes/internal/contracts"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type responseBody struct {
	io.Reader
	closeErr error
	closed   int
	read     int
}

func (b *responseBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	b.read += n
	return n, err
}
func (b *responseBody) Close() error {
	b.closed++
	return b.closeErr
}

func responseClient(status int, body *responseBody) *Client {
	return &Client{URL: "https://controller.invalid", HTTP: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: status, Header: make(http.Header), Body: body}, nil
	})}}
}

func TestExplicitOperationAcknowledgments(t *testing.T) {
	for _, tc := range []struct {
		method, path, ack string
	}{
		{"POST", "/v1/runs", `"run_id":"run"`},
		{"POST", "/v1/receipt", `"received":true`},
		{"POST", "/v1/control/ack", `"received":true`},
		{"POST", "/v1/lost-spool", `"received":true`},
		{"POST", "/v1/resource-stop", `"received":true`},
		{"POST", "/v1/resource-policy", `"received":true`},
		{"POST", "/v1/candidate", `"raw_published":"` + strings.Repeat("a", 64) + `"`},
		{"POST", "/v1/final", `"quiescent":true`},
		{"PUT", "/v1/artifacts/digest?assignment=original", `"published":true`},
	} {
		t.Run(tc.path, func(t *testing.T) {
			for _, valid := range []bool{false, true} {
				body := `{"schema_version":1}`
				if valid {
					body = `{"schema_version":1,` + tc.ack + `}`
				}
				r := &responseBody{Reader: strings.NewReader(body)}
				err := responseClient(200, r).Do(context.Background(), tc.method, tc.path, nil, nil)
				if valid && err != nil || !valid && !errors.Is(err, ErrProtocol) {
					t.Fatalf("valid=%v: %v", valid, err)
				}
				if r.closed != 1 {
					t.Fatalf("body closed %d times", r.closed)
				}
			}
		})
	}
	for _, tc := range []struct{ method, path, body string }{
		{"POST", "/v1/receipt", `{"schema_version":2,"received":true}`},
		{"POST", "/v1/receipt", `{"schema_version":1,"published":true}`},
		{"POST", "/v1/candidate", `{"schema_version":1,"raw_published":"short"}`},
		{"POST", "/v1/unknown", `{"schema_version":1,"received":true}`},
		{"GET", "/v1/artifacts/digest", `{"schema_version":1,"published":true}`},
	} {
		err := responseClient(200, &responseBody{Reader: strings.NewReader(tc.body)}).Do(context.Background(), tc.method, tc.path, nil, nil)
		if !errors.Is(err, ErrProtocol) {
			t.Fatalf("accepted incompatible acknowledgment on %s %s: %v", tc.method, tc.path, err)
		}
	}
}

func TestStrictBoundedMetadataDecoding(t *testing.T) {
	for _, body := range []string{
		`{"schema_version":1,"received":true,"unknown":1}`,
		`{"schema_version":1,"schema_version":1,"received":true}`,
		`{"schema_version":1,"received":true} {}`,
		`{"schema_version":`,
		strings.Repeat(" ", contracts.MaxMetadataBytes+2),
	} {
		for _, withDestination := range []bool{false, true} {
			var ack contracts.Acknowledgment
			var dst any
			if withDestination {
				dst = &ack
			}
			r := &responseBody{Reader: strings.NewReader(body)}
			err := responseClient(200, r).Do(context.Background(), "POST", "/v1/receipt", nil, dst)
			if !errors.Is(err, ErrProtocol) || r.closed != 1 || r.read > contracts.MaxMetadataBytes+1 {
				t.Fatalf("destination=%v: err=%v closed=%d read=%d", withDestination, err, r.closed, r.read)
			}
		}
	}
	// A nonnil destination leaves version/identity semantics to the caller.
	var ack contracts.Acknowledgment
	err := responseClient(200, &responseBody{Reader: strings.NewReader(`{"schema_version":9}`)}).Do(context.Background(), "POST", "/v1/receipt", nil, &ack)
	if err != nil || ack.SchemaVersion != 9 {
		t.Fatalf("destination semantic ownership changed: %+v, %v", ack, err)
	}
}

func TestHTTP200OnlyAndBoundedRemoteErrors(t *testing.T) {
	for _, status := range []int{201, 204, 400, 503} {
		r := &responseBody{Reader: strings.NewReader(strings.Repeat("x", 5000))}
		err := responseClient(status, r).Do(context.Background(), "POST", "/v1/receipt", nil, nil)
		var remote *HTTPError
		if !errors.As(err, &remote) || remote.Status != status || remote.Body != strings.Repeat("x", 4096) || r.read != 4096 || r.closed != 1 {
			t.Fatalf("status=%d: err=%v read=%d closed=%d", status, err, r.read, r.closed)
		}
	}
}

func TestDoEncodingAndCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	client := &Client{URL: "https://controller.invalid", HTTP: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		body, err := io.ReadAll(req.Body)
		if err != nil || string(body) != `{"request":"original"}` || req.Header.Get("Content-Type") != "application/json" || req.Method != "POST" || req.URL.Path != "/v1/receipt" {
			t.Fatalf("request changed: body=%q err=%v request=%+v", body, err, req)
		}
		cancel()
		return nil, req.Context().Err()
	})}}
	err := client.Do(ctx, "POST", "/v1/receipt", map[string]string{"request": "original"}, nil)
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("caller cancellation lost: calls=%d err=%v", calls, err)
	}
	if err = client.Do(context.Background(), "POST", "/v1/receipt", make(chan int), nil); err == nil || calls != 1 {
		t.Fatalf("unencodable request reached transport: calls=%d err=%v", calls, err)
	}
}

func TestPublishPreservesStreamingAndHeaders(t *testing.T) {
	for _, assignment := range []string{"", "original-assignment"} {
		payload := strings.Repeat("x", contracts.MaxMetadataBytes+1)
		calls := 0
		client := &Client{URL: "https://controller.invalid", HTTP: &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			calls++
			body, err := io.ReadAll(req.Body)
			if err != nil || string(body) != payload || req.Method != "PUT" || req.URL.Path != "/v1/artifacts/digest" || req.URL.Query().Get("assignment") != assignment || req.Header.Get("X-Artifact-Size") != fmt.Sprint(len(payload)) || req.Header.Get("Content-Type") != "" {
				t.Fatalf("publication request changed: bytes=%d err=%v request=%+v", len(body), err, req)
			}
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"schema_version":1,"published":true}`))}, nil
		})}}
		if err := client.Publish(context.Background(), "digest", int64(len(payload)), assignment, strings.NewReader(payload)); err != nil || calls != 1 {
			t.Fatalf("assignment=%q: calls=%d err=%v", assignment, calls, err)
		}
	}
}

func TestResponseCloseErrorSurvivesJoinedOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		status     int
	}{
		{"success", `{"schema_version":1,"received":true}`, 200},
		{"protocol", `{}`, 200},
		{"remote", "unavailable", 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cause := errors.New("private close cause")
			body := &responseBody{Reader: strings.NewReader(tc.body), closeErr: cause}
			err := responseClient(tc.status, body).Do(context.Background(), "POST", "/v1/receipt", nil, nil)
			wrapped := errors.Join(context.Canceled, fmt.Errorf("outer: %w", errors.Join(io.ErrUnexpectedEOF, err)))
			var closeFailure *ResponseCloseError
			if !errors.As(wrapped, &closeFailure) || closeFailure.Unwrap() != cause || !errors.Is(wrapped, cause) || body.closed != 1 {
				t.Fatalf("close provenance lost: %v, closed=%d", wrapped, body.closed)
			}
			if closeFailure.Error() != "controller response closure failed" || strings.Contains(err.Error(), cause.Error()) {
				t.Fatalf("unsafe close wording: %v", err)
			}
			if tc.name == "protocol" && !errors.Is(wrapped, ErrProtocol) {
				t.Fatal("protocol failure lost in close join", wrapped)
			}
			if tc.name == "remote" {
				var remote *HTTPError
				if !errors.As(wrapped, &remote) || remote.Status != 503 || remote.Body != tc.body {
					t.Fatal("remote failure lost in close join", wrapped)
				}
			}
		})
	}
}

func TestNewClientHTTPSMTLSAndTimeout(t *testing.T) {
	if _, err := NewClient("http://controller.invalid", "", "", ""); err == nil || err.Error() != "HTTPS required" {
		t.Fatal("unencrypted endpoint accepted", err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "synthetic controller and client"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	identity, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(certPEM)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			t.Error("client identity was not verified")
		}
		_, _ = io.WriteString(w, `{"schema_version":1,"received":true}`)
	}))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{identity}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert}
	server.StartTLS()
	defer server.Close()
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	if err = os.WriteFile(certPath, certPEM, 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(keyPath, keyPEM, 0600); err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(server.URL+"///", certPath, certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	defer client.HTTP.CloseIdleConnections()
	transport := client.HTTP.Transport.(*http.Transport)
	if client.URL != server.URL || client.HTTP.Timeout != 10*time.Second || transport.TLSClientConfig.MinVersion != tls.VersionTLS13 || len(transport.TLSClientConfig.Certificates) != 1 || transport.TLSClientConfig.InsecureSkipVerify {
		t.Fatal("HTTPS/mTLS configuration changed")
	}
	if err = client.Do(context.Background(), "POST", "/v1/receipt", nil, nil); err != nil {
		t.Fatal("synthetic mTLS request failed", err)
	}
	invalidCA := filepath.Join(dir, "invalid.pem")
	if err = os.WriteFile(invalidCA, []byte("invalid CA"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = NewClient(server.URL, invalidCA, certPath, keyPath); err == nil || err.Error() != "invalid CA" {
		t.Fatal("invalid CA accepted", err)
	}
	if _, err = NewClient(server.URL, certPath, certPath, invalidCA); err == nil {
		t.Fatal("invalid identity key accepted")
	}
}
