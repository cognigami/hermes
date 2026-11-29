package kaggle

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"hermes/internal/contracts"
)

func TestCPUHTTPCodePathSaveIdentityAndExactRecovery(t *testing.T) {
	for _, mode := range []string{"found", "get-429", "wrong-source", "shape:none", "shape:NONE", "shape:cpu", "shape:gpu"} {
		t.Run(mode, func(t *testing.T) {
			intent, input, source := cpuFixture(t)
			var saves, gets atomic.Int64
			var recoverGet atomic.Bool
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/kernels.KernelsApiService/SaveKernel":
					saves.Add(1)
					w.Header().Set("Content-Type", "application/json")
					// Observed wire shape, with only owner/slug/version/ID anonymized.
					_, _ = w.Write([]byte(`{"ref":"/code/owner/planned-private","url":"https://www.kaggle.com/code/owner/planned-private","versionNumber":7,"kernelId":99}`))
				case "/v1/kernels.KernelsApiService/GetKernel":
					gets.Add(1)
					var request cpuVersionRequest
					if err := contracts.Decode(r.Body, &request); err != nil {
						t.Error(err)
					}
					if request.UserName != "owner" || request.KernelSlug != "planned-private" || request.VersionLabel != "v7" {
						t.Error("foreign or latest correlation request", request)
					}
					if mode == "get-429" && !recoverGet.Load() {
						http.Error(w, "remote throttle", http.StatusTooManyRequests)
						return
					}
					response := cpuCorrelated(source, 7)
					response.Metadata.MachineShape = "None" // Exact observed CPU sentinel.
					if strings.HasPrefix(mode, "shape:") && !recoverGet.Load() {
						response.Metadata.MachineShape = strings.TrimPrefix(mode, "shape:")
					}
					if mode == "wrong-source" && !recoverGet.Load() {
						response.Blob.Source = "wrong source"
					}
					cpuJSON(t, w, response)
				default:
					t.Error("unexpected RPC", r.URL.Path)
					http.Error(w, "unexpected", 500)
				}
			}))
			defer server.Close()
			cfg := cpuConfig(server, &input, source)
			provider, err := NewCPUHTTP(cfg)
			if err != nil {
				t.Fatal(err)
			}
			result, err := provider.Submit(context.Background(), intent)
			expected := Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}
			if result.CandidateExecution == nil || *result.CandidateExecution != expected || saves.Load() != 1 || gets.Load() != 1 {
				t.Fatal("code-path/URL exact creation hint lost", result, err)
			}
			if mode == "found" {
				if err != nil || result.Disposition != Found || result.Execution == nil || *result.Execution != expected {
					t.Fatal("checked code-path/URL execution not found", result, err)
				}
			} else if !errors.Is(err, ErrSubmissionUnresolved) || result.Disposition != Unknown || result.Execution != nil {
				t.Fatal("unverified code-path/URL candidate became execution", result, err)
			}
			cfg.KnownExecution = result.CandidateExecution
			recoverGet.Store(true)
			recovered, err := NewCPUHTTP(cfg)
			if err != nil {
				t.Fatal(err)
			}
			result, err = recovered.ResolveSubmission(context.Background(), intent)
			if err != nil || result.Disposition != Found || result.Execution == nil || *result.Execution != expected || saves.Load() != 1 || gets.Load() != 2 {
				t.Fatal("exact candidate recovery repushed or lost source correlation", result, err)
			}
		})
	}
}

func TestCPUHTTPCodePathSaveRejectsUnboundIdentity(t *testing.T) {
	for _, test := range []struct {
		name  string
		field string
		value any
	}{
		{"missing-url", "url", nil},
		{"empty-url", "url", ""},
		{"http", "url", "http://www.kaggle.com/code/owner/planned-private"},
		{"foreign-host", "url", "https://evil.example/code/owner/planned-private"},
		{"foreign-owner", "url", "https://www.kaggle.com/code/foreign/planned-private"},
		{"foreign-slug", "url", "https://www.kaggle.com/code/owner/foreign"},
		{"wrong-path", "url", "https://www.kaggle.com/owner/planned-private"},
		{"trailing-slash", "url", "https://www.kaggle.com/code/owner/planned-private/"},
		{"encoded-path", "url", "https://www.kaggle.com/code/owner%2fplanned-private"},
		{"query", "url", "https://www.kaggle.com/code/owner/planned-private?version=7"},
		{"fragment", "url", "https://www.kaggle.com/code/owner/planned-private#version7"},
		{"userinfo", "url", "https://someone@www.kaggle.com/code/owner/planned-private"},
		{"conflicting-ref", "ref", "foreign/planned-private"},
		{"missing-ref", "ref", nil},
		{"empty-ref", "ref", ""},
		{"foreign-path-ref", "ref", "/code/foreign/planned-private"},
		{"foreign-slug-ref", "ref", "/code/owner/foreign"},
		{"encoded-ref", "ref", "/code/owner%2fplanned-private"},
		{"query-ref", "ref", "/code/owner/planned-private?version=7"},
		{"fragment-ref", "ref", "/code/owner/planned-private#version7"},
		{"missing-version", "versionNumber", nil},
		{"zero-version", "versionNumber", 0},
		{"negative-version", "versionNumber", -1},
		{"missing-kernel", "kernelId", nil},
		{"zero-kernel", "kernelId", 0},
		{"negative-kernel", "kernelId", -1},
	} {
		t.Run(test.name, func(t *testing.T) {
			intent, input, source := cpuFixture(t)
			var saves, gets atomic.Int64
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/kernels.KernelsApiService/SaveKernel" {
					saves.Add(1)
					reply := map[string]any{"ref": "/code/owner/planned-private", "url": "https://www.kaggle.com/code/owner/planned-private", "versionNumber": 7, "kernelId": 99}
					if test.value == nil {
						delete(reply, test.field)
					} else {
						reply[test.field] = test.value
					}
					cpuJSON(t, w, reply)
					return
				}
				gets.Add(1)
				http.Error(w, "identity must fail before correlation", 500)
			}))
			defer server.Close()
			provider, err := NewCPUHTTP(cpuConfig(server, &input, source))
			if err != nil {
				t.Fatal(err)
			}
			result, err := provider.Submit(context.Background(), intent)
			if !errors.Is(err, ErrSubmissionUnresolved) || result.Disposition != Unknown || result.CandidateExecution != nil || result.Execution != nil || saves.Load() != 1 || gets.Load() != 0 {
				t.Fatal("unbound response identity granted an exact hint", result, err)
			}
			result, err = provider.ResolveSubmission(context.Background(), intent)
			if !errors.Is(err, ErrSubmissionUnresolved) || result.CandidateExecution != nil || result.Execution != nil || saves.Load() != 1 || gets.Load() != 0 {
				t.Fatal("missing hint triggered latest lookup or repush", result, err)
			}
		})
	}
}
