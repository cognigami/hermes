package agent

import (
	"context"
	"errors"
	"fmt"
	"hermes/internal/controllerclient"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type retryResponseBody struct {
	io.Reader
	closeErr error
}

func (b retryResponseBody) Close() error { return b.closeErr }

func TestRetryRefusesNestedJoinedResponseCloseFailure(t *testing.T) {
	for _, status := range []int{200, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			closeCause := errors.New("independent response closure failure")
			transportCause := errors.New("retryable transport failure")
			calls := 0
			client := &controllerclient.Client{URL: "https://controller.invalid", HTTP: &http.Client{Transport: testTransport(func(*http.Request) (*http.Response, error) {
				calls++
				var body io.ReadCloser = io.NopCloser(strings.NewReader(`{"schema_version":1,"received":true}`))
				responseStatus := 200
				if calls == 1 {
					responseStatus = status
					body = retryResponseBody{Reader: strings.NewReader(`{"schema_version":1,"received":true}`), closeErr: closeCause}
				}
				// A later successful reply must not hide the first owned Close failure.
				return &http.Response{StatusCode: responseStatus, Header: make(http.Header), Body: body}, nil
			})}}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			var failure, original error
			for {
				failure = client.Do(ctx, "POST", "/v1/receipt", nil, nil)
				if failure == nil {
					break
				}
				original = errors.Join(transportCause, fmt.Errorf("delivery: %w", errors.Join(io.ErrUnexpectedEOF, failure)))
				if failure = retry(ctx, original); failure != nil {
					break
				}
			}
			var closeFailure *controllerclient.ResponseCloseError
			if calls != 1 || failure != original || !errors.Is(failure, closeCause) || !errors.Is(failure, transportCause) || !errors.As(failure, &closeFailure) || closeFailure.Unwrap() != closeCause {
				t.Fatalf("response-close failure retried or hidden: calls=%d err=%v", calls, failure)
			}
		})
	}
}
