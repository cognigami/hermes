package kaggle

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestCPUHTTPLogsExistingClientTimeoutRemainsMeaningful(t *testing.T) {
	closed := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(closed)
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, ": waiting\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer server.Close()
	_, input, source := cpuFixture(t)
	cfg := cpuConfig(server, &input, source)
	cfg.Client.Timeout = time.Second
	provider, err := NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	parent := context.Background()
	_, err = provider.ReadLogs(parent, cpuLogsRef(), func(CPULogEntry) error { return nil })
	if !errors.Is(err, context.DeadlineExceeded) || parent.Err() != nil {
		t.Fatal("client timeout lost origin", err)
	}
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("timed-out provider request not closed")
	}
}
