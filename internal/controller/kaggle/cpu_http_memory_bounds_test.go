package kaggle

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

func TestCPUHTTPMemoryDiagnosticsRetainsIndependentMetadataByteCap(t *testing.T) {
	_, input, source := cpuFixture(t)
	_, body, _ := strings.Cut(source.Text, "\n")
	binding := source.Binding
	binding.MemoryDiagnosticsVersion = contracts.MemoryDiagnosticsVersion
	var err error
	source, err = BindCPUPreparedSource(binding, body)
	if err != nil {
		t.Fatal(err)
	}
	var server *httptest.Server
	server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/kernels.KernelsApiService/DownloadKernelOutput":
			w.Header().Set("Location", server.URL+"/download")
			w.WriteHeader(http.StatusFound)
		case "/download":
			w.Header().Set("Content-Length", fmt.Sprint(contracts.MaxMemoryDiagnosticsBytes+1))
			w.Write([]byte(strings.Repeat("x", int(contracts.MaxMemoryDiagnosticsBytes)+1)))
		default:
			t.Error("unexpected synthetic diagnostics operation")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	cfg := cpuConfig(server, &input, source)
	cfg.MaxOutputBytes = 1 << 20
	provider, err := NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ref := Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}
	if stream, err := provider.OpenOutput(context.Background(), ref, contracts.MemoryDiagnosticsPath); err == nil || stream != nil {
		if stream != nil {
			stream.Close()
		}
		t.Fatal("ordinary larger output limit bypassed diagnostics byte cap")
	}
}
