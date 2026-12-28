package kaggle

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

func TestCPUHTTPMemoryDiagnosticsRequireOriginalStampedModeAndExactPath(t *testing.T) {
	for _, mode := range []int{0, contracts.MemoryDiagnosticsVersion} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			intent, input, source := cpuFixture(t)
			_, body, _ := strings.Cut(source.Text, "\n")
			binding := source.Binding
			binding.MemoryDiagnosticsVersion = mode
			var err error
			source, err = BindCPUPreparedSource(binding, body)
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			var server *httptest.Server
			server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				switch r.URL.Path {
				case "/v1/kernels.KernelsApiService/ListKernelSessionOutput":
					var request cpuFilesRequest
					if err := contracts.Decode(r.Body, &request); err != nil || request.VersionLabel != "v7" || request.UserName != "owner" || request.KernelSlug != "planned-private" {
						t.Error("diagnostics listing lost exact original execution")
					}
					cpuJSON(t, w, map[string]any{"files": []map[string]string{{"fileName": binding.PublicationPrefix + "/" + contracts.MemoryDiagnosticsPath}}})
				case "/v1/kernels.KernelsApiService/DownloadKernelOutput":
					var request struct {
						OwnerSlug, KernelSlug, FilePath string
						VersionNumber                   int64
					}
					if err := contracts.Decode(r.Body, &request); err != nil || request.VersionNumber != 7 || request.OwnerSlug != "owner" || request.KernelSlug != "planned-private" || request.FilePath != binding.PublicationPrefix+"/"+contracts.MemoryDiagnosticsPath {
						t.Error("diagnostics download changed exact original path/version")
					}
					w.Header().Set("Location", server.URL+"/download")
					w.WriteHeader(http.StatusFound)
				case "/download":
					if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
						t.Error("diagnostics download inherited credentials")
					}
					w.Write([]byte("{}"))
				default:
					t.Error("unexpected synthetic operation")
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			provider, err := NewCPUHTTP(cpuConfig(server, &input, source))
			if err != nil {
				t.Fatal(err)
			}
			if provider.MemoryDiagnosticsVersion() != mode || provider.ValidatePreparedIntent(intent) != nil {
				t.Fatal("source validation lost immutable diagnostics mode")
			}
			ref := Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}
			page, err := provider.ListOutputs(context.Background(), ref, "")
			if mode == 0 {
				if err == nil || len(page.Entries) != 0 {
					t.Fatal("legacy source gained diagnostics listing authority")
				}
			} else if err != nil || len(page.Entries) != 1 || page.Entries[0].Path != contracts.MemoryDiagnosticsPath || page.Complete {
				t.Fatal("v1 exact diagnostics path unavailable or marked complete", err)
			}
			stream, err := provider.OpenOutput(context.Background(), ref, contracts.MemoryDiagnosticsPath)
			if mode == 0 {
				if err == nil || stream != nil || calls != 1 {
					t.Fatal("legacy source opened diagnostics or performed denied HTTP")
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				data, readErr := io.ReadAll(stream)
				closeErr := stream.Close()
				if readErr != nil || closeErr != nil || string(data) != "{}" || calls != 3 {
					t.Fatal("bounded diagnostics stream changed", readErr, closeErr)
				}
			}
			before := calls
			for _, name := range []string{"diagnostics/memory-v2.json", "diagnostics/memory-v1.json/child", "diagnostics/../diagnostics/memory-v1.json", "memory-v1.json", "diagnostics/secret.json"} {
				if stream, err := provider.OpenOutput(context.Background(), ref, name); err == nil || stream != nil {
					t.Fatal("unsupported diagnostic path accepted")
				}
			}
			if calls != before {
				t.Fatal("denied diagnostic paths reached provider HTTP")
			}
		})
	}
}

func TestCPUHTTPMemoryDiagnosticsRejectUnsupportedOrUnstampedConfiguration(t *testing.T) {
	_, input, source := cpuFixture(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("configuration validation performed provider HTTP")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	for _, mode := range []int{-1, 2, 100} {
		cfg := cpuConfig(server, &input, source)
		cfg.Source.Binding.MemoryDiagnosticsVersion = mode
		if _, err := NewCPUHTTP(cfg); err == nil {
			t.Fatal("unsupported diagnostics mode accepted")
		}
	}
	cfg := cpuConfig(server, &input, source)
	cfg.Source.Binding.MemoryDiagnosticsVersion = contracts.MemoryDiagnosticsVersion
	if _, err := NewCPUHTTP(cfg); err == nil {
		t.Fatal("mutable binding enabled diagnostics absent from original stamp")
	}
	cfg.Source.Text = "unstamped inert fixture"
	cfg.Source.SHA256 = contracts.Hash([]byte(cfg.Source.Text))
	if _, err := NewCPUHTTP(cfg); err == nil {
		t.Fatal("unstamped source enabled diagnostics")
	}
}
