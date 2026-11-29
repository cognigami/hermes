package kaggle

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func TestCPUHTTPStatusOmittedDefaultRemainsRawUnknown(t *testing.T) {
	for _, test := range []struct {
		name, body, raw, failure string
	}{
		{"omitted-default", `{}`, "", ""},
		{"numeric-zero", `{"status":0}`, "0", ""},
		{"queued-string", `{"status":"QUEUED"}`, `"QUEUED"`, ""},
		{"complete-string", `{"status":"COMPLETE"}`, `"COMPLETE"`, ""},
		{"null-field", `{"status":null}`, "null", ""},
		{"failure-without-status", `{"failureMessage":"diagnostic only"}`, "", "diagnostic only"},
	} {
		t.Run(test.name, func(t *testing.T) {
			intent, input, source := cpuFixture(t)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.URL.Path != "/v1/kernels.KernelsApiService/GetKernelSessionStatus" {
					t.Error("unexpected status operation", r.Method, r.URL.Path)
				}
				var request cpuVersionRequest
				if err := contracts.Decode(r.Body, &request); err != nil {
					t.Error(err)
				}
				if request.UserName != "owner" || request.KernelSlug != "planned-private" || request.VersionLabel != "v7" {
					t.Error("status did not address exact original version", request)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(test.body))
			}))
			defer server.Close()
			provider, err := NewCPUHTTP(cpuConfig(server, &input, source))
			if err != nil {
				t.Fatal(err)
			}
			ref := Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}
			status, err := provider.Status(context.Background(), ref)
			if err != nil || string(status.RawStatus) != test.raw || status.FailureMessage != test.failure || status.Observation.Terminal {
				t.Fatal("raw status invented meaning or rejected legitimate default", status, err)
			}
			if test.raw == "" && status.RawStatus != nil {
				t.Fatal("omission was replaced with a synthesized status", status.RawStatus)
			}
			if err = status.Observation.Validate(ref, intent.Key, intent.Stage.Bundle.BundleDigest); err != nil {
				t.Fatal(err)
			}
			observation, err := provider.Observe(context.Background(), ref)
			if err != nil || observation.Terminal || observation.Validate(ref, intent.Key, intent.Stage.Bundle.BundleDigest) != nil {
				t.Fatal("unknown/raw observation lost identity or became terminal", observation, err)
			}
		})
	}
}

func TestCPUHTTPStatusStillRejectsInvalidResponseEnvelopes(t *testing.T) {
	for _, body := range []string{`null`, `[]`, `0`, `true`, `"QUEUED"`, ``, `{"status":`, `{"unknown":true}`, `{"status":0,"STATUS":1}`, `{} {}`} {
		t.Run(body, func(t *testing.T) {
			intent, input, source := cpuFixture(t)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			provider, err := NewCPUHTTP(cpuConfig(server, &input, source))
			if err != nil {
				t.Fatal(err)
			}
			ref := Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}
			status, err := provider.Status(context.Background(), ref)
			if err == nil || status.Observation.Terminal || status.Observation.Validate(ref, intent.Key, intent.Stage.Bundle.BundleDigest) != nil {
				t.Fatal("invalid status envelope became a successful observation", status, err)
			}
		})
	}
}

func TestCPUHTTPOmittedStatusDoesNotHideRemoteErrorOrigin(t *testing.T) {
	intent, input, source := cpuFixture(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "2")
		http.Error(w, "not JSON: remote throttle", http.StatusTooManyRequests)
	}))
	defer server.Close()
	provider, err := NewCPUHTTP(cpuConfig(server, &input, source))
	if err != nil {
		t.Fatal(err)
	}
	ref := Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}
	status, err := provider.Status(context.Background(), ref)
	var remote *CPUHTTPError
	var malformed *json.SyntaxError
	if !errors.As(err, &remote) || remote.Status != 429 || !errors.As(err, &malformed) || remote.Unwrap() != malformed || status.Observation.RetryAfter != 2*time.Second || status.Observation.Terminal || status.Observation.Validate(ref, intent.Key, intent.Stage.Bundle.BundleDigest) != nil {
		t.Fatal("remote failure lost typed origin, retry hint or nonterminal identity", status, err)
	}
}
