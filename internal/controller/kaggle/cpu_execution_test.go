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

func TestCPUExactOwnedLogicalTerminal(t *testing.T) {
	for _, test := range []struct {
		name, status, changed string
		known, terminal       bool
	}{
		{"complete", `"COMPLETE"`, "", true, true},
		{"error", `"ERROR"`, "", true, true},
		{"cancel-status", `"CANCEL_ACKNOWLEDGED"`, "", true, true},
		{"queued", `"QUEUED"`, "", true, false},
		{"running", `"RUNNING"`, "", true, false},
		{"cancel-requested", `"CANCEL_REQUESTED"`, "", true, false},
		{"new-script", `"NEW_SCRIPT"`, "", true, false},
		{"numeric", `2`, "", true, false},
		{"lowercase", `"complete"`, "", true, false},
		{"unknown", `"UNKNOWN"`, "", true, false},
		{"absent", "", "", true, false},
		{"unbound", `"COMPLETE"`, "", false, false},
		{"wrong-source", `"COMPLETE"`, "source", true, false},
		{"wrong-version", `"COMPLETE"`, "version", true, false},
		{"wrong-input", `"COMPLETE"`, "input", true, false},
		{"public", `"COMPLETE"`, "privacy", true, false},
		{"correlation-throttled", `"COMPLETE"`, "throttle", true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			intent, input, source := cpuFixture(t)
			ref := Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}
			statuses, correlations := 0, 0
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request cpuVersionRequest
				if err := contracts.Decode(r.Body, &request); err != nil {
					t.Error("invalid exact-version request")
				}
				if request.UserName != ref.Owner || request.KernelSlug != ref.Slug || request.VersionLabel != "v7" {
					t.Error("observation did not address original exact execution")
				}
				switch r.URL.Path {
				case "/v1/kernels.KernelsApiService/GetKernelSessionStatus":
					statuses++
					if test.status == "" {
						cpuJSON(t, w, map[string]any{})
					} else {
						cpuJSON(t, w, cpuStatusResponse{Status: json.RawMessage(test.status)})
					}
				case "/v1/kernels.KernelsApiService/GetKernel":
					correlations++
					if test.changed == "throttle" {
						w.Header().Set("Retry-After", "7")
						http.Error(w, "retry later", http.StatusTooManyRequests)
						return
					}
					reply := cpuCorrelated(source, ref.Version)
					switch test.changed {
					case "source":
						reply.Blob.Source += "changed"
					case "version":
						version := int64(8)
						reply.Metadata.CurrentVersionNumber = &version
					case "input":
						reply.Metadata.DatasetDataSources = []string{"foreign/input"}
					case "privacy":
						private := false
						reply.Metadata.IsPrivate = &private
					}
					cpuJSON(t, w, reply)
				default:
					t.Error("logical observation attempted an external effect")
					http.Error(w, "unexpected operation", http.StatusBadRequest)
				}
			}))
			defer server.Close()
			cfg := cpuConfig(server, &input, source)
			if test.known {
				cfg.KnownExecution = &ref
			}
			provider, err := NewCPUHTTP(cfg)
			if err != nil {
				t.Fatal(err)
			}
			observation, err := provider.Observe(context.Background(), ref)
			if (err != nil) != (test.changed != "") || observation.Terminal != test.terminal {
				t.Fatal("incorrect exact-owned logical execution disposition")
			}
			kind, _ := json.Marshal(observation.TerminalStatus)
			if test.terminal && string(kind) != test.status || !test.terminal && observation.TerminalStatus != "" {
				t.Fatal("unqualified or incorrect terminal status kind")
			}
			if test.changed == "throttle" {
				var remote *CPUHTTPError
				if !errors.As(err, &remote) || remote.Status != http.StatusTooManyRequests || observation.RetryAfter != 7*time.Second {
					t.Fatal("terminal correlation lost actual remote backoff")
				}
			}
			if err := observation.Validate(ref, intent.Key, intent.Stage.Bundle.BundleDigest); err != nil {
				t.Fatal("observation lost original identity")
			}
			wantCorrelations := 0
			if test.known && cpuLogicalTerminal(json.RawMessage(test.status)) {
				wantCorrelations = 1
			}
			if statuses != 1 || correlations != wantCorrelations {
				t.Fatal("observation did not use bounded qualified read-only operations")
			}
		})
	}
}
