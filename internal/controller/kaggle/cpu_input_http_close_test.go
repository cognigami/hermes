package kaggle

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type cpuInputFailingResponseBody struct {
	io.Reader
	closeErr error
	closes   int
}

func (b *cpuInputFailingResponseBody) Close() error { b.closes++; return b.closeErr }

func TestCPUInputPOSTResponseCloseFailureRemainsIndependent(t *testing.T) {
	manifest, checkpoint := cpuDatasetWireFixture(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unexpected real request") }))
	defer server.Close()
	closeErr := errors.New("https://synthetic.invalid/SYNTHETIC_CAPABILITY close failure")
	readErr := errors.Join(context.Canceled, io.ErrUnexpectedEOF)
	for _, operation := range []string{"blob", "create"} {
		for _, mode := range []string{"valid", "http", "decode", "read-cancel"} {
			t.Run(operation+"/"+mode, func(t *testing.T) {
				body := cpuInputSyntheticHandle
				if operation == "create" {
					body = `{}`
				}
				status := http.StatusOK
				if mode == "http" {
					status = http.StatusTooManyRequests
				}
				if mode == "decode" {
					body = `{"SYNTHETIC_CAPABILITY":true}`
				}
				var reader io.Reader = strings.NewReader(body)
				if mode == "read-cancel" {
					reader = cpuInputErrorReader{err: readErr}
				}
				owned := &cpuInputFailingResponseBody{Reader: reader, closeErr: closeErr}
				calls := 0
				cfg := cpuConfig(server, nil, PreparedSource{})
				client := *cfg.Client
				client.Transport = cpuInputRoundTripFunc(func(request *http.Request) (*http.Response, error) {
					calls++
					request.Body.Close()
					return &http.Response{StatusCode: status, Header: http.Header{"Retry-After": []string{"7"}}, Body: owned}, nil
				})
				cfg.Client = &client
				provider, err := NewCPUHTTP(cfg)
				if err != nil {
					t.Fatal(err)
				}
				err = cpuInputHTTPCall(context.Background(), provider, operation, manifest, checkpoint)
				if err == nil || !errors.Is(err, closeErr) || strings.Contains(err.Error(), "SYNTHETIC_CAPABILITY") || calls != 1 || owned.closes != 1 {
					t.Fatal("owned close failed silently, leaked or repeated", err, calls, owned.closes)
				}
				if mode == "http" {
					var remote *CPUHTTPError
					if !errors.As(err, &remote) || remote.Status != status || remote.RetryAfter != 7*time.Second || remote.bodyError != nil {
						t.Fatal("close was folded into remote decode provenance", err)
					}
				}
				if mode == "read-cancel" && (!errors.Is(err, context.Canceled) || !errors.Is(err, io.ErrUnexpectedEOF)) {
					t.Fatal("read/cancel sibling disappeared", err)
				}
			})
		}
	}
}
