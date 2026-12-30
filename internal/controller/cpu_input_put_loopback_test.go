package controller

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// These real TLS/HTTP1 failures characterize the current policy, not an old
// incident. No fake RoundTripper supplies their errors, and no new failure is
// made operational by this fixture.
func TestCPUInputPUTCommandTransportFailureBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name    string
		wire    string
		pending bool
		eof     error
	}{
		{"clean-eof", "", true, io.EOF},
		{"incomplete-status", "HTTP/1.1", false, nil},
		{"malformed-status", "HTTP/1.1 xyz synthetic\r\n\r\n", false, nil},
		{"incomplete-headers", "HTTP/1.1 200 OK\r\nX-Synthetic:", true, io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := ciNew(t)
			if scratch := os.Getenv("HERMES_TEST_CPU_INPUT_OUTAGE_TMPDIR"); scratch != "" && !strings.HasPrefix(f.f.cfg.Root, scratch+string(os.PathSeparator)) {
				t.Fatal("synthetic controller fixture escaped the explicitly owned scratch root")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			wireDone := make(chan struct{})
			setup := ciCommandTransport(t, f, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ciCommandProtocol(t, r)
				if r.Method != http.MethodPut {
					f.serveInput(w, r)
					return
				}
				defer close(wireDone)
				f.puts.Add(1)
				_, state, ok := f.stageState()
				if !ok || !state.Uploads[0].Started || state.Uploads[0].Token == "" || state.Uploads[0].Complete || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
					t.Error("PUT did not retain its original unsigned upload authority")
				}
				body, readErr := io.ReadAll(r.Body)
				artifact := f.manifest.Files[0].Artifact
				if readErr != nil || int64(len(body)) != artifact.Size || contracts.Hash(body) != artifact.Digest {
					t.Error("loopback server did not consume the complete authorized source")
				}
				conn, buffered, hijackErr := w.(http.Hijacker).Hijack()
				if hijackErr != nil {
					t.Error("loopback HTTP1 connection could not be owned")
					return
				}
				// Complete the real request before ending or corrupting only its
				// remote reply. Close is joined here, not left to Server.Close.
				defer func() {
					if closeErr := conn.Close(); closeErr != nil {
						t.Error("owned loopback connection close failed")
					}
				}()
				if _, writeErr := buffered.WriteString(tc.wire); writeErr != nil {
					t.Error("synthetic reply write failed")
				}
				if flushErr := buffered.Flush(); flushErr != nil {
					t.Error("synthetic reply flush failed")
				}
			}))
			var diagnostic bytes.Buffer
			writer, flags, prefix := log.Writer(), log.Flags(), log.Prefix()
			log.SetOutput(&diagnostic)
			log.SetFlags(0)
			log.SetPrefix("")
			t.Cleanup(func() { log.SetOutput(writer); log.SetFlags(flags); log.SetPrefix(prefix) })
			msDue(t, f.f.c, f.owner.ID)
			owner, err := f.f.c.AdvanceKaggleCPUSession(ctx, setup, nil)
			select {
			case <-wireDone:
			case <-ctx.Done():
				t.Fatal("loopback reply owner did not finish within the fixture bound")
			}
			var put *kaggle.CPUInputPUTError
			if !errors.Is(err, kaggle.ErrCPUInputUnresolved) || !errors.As(err, &put) || !put.DoError || put.SourceError || put.FileCloseError || put.ResponseCloseError || ctx.Err() != nil {
				t.Fatal("real reply failure lost owning-boundary facts or hit a local/context failure")
			}
			if f.puts.Load() != 1 || f.starts.Load() != 1 || f.creates.Load() != 0 || f.inspections.Load() != 0 || owner.Phase != ManagedStaging || !owner.SlotHeld || owner.ActiveInstance != "" || owner.PreparedSource != nil {
				t.Fatal("reply uncertainty changed original ownership or repeated an effect")
			}
			if put.EOFQualified != tc.pending || managedCPUCommittedPending(err) != tc.pending || errors.Is(err, io.EOF) != (tc.eof == io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) != (tc.eof == io.ErrUnexpectedEOF) {
				t.Fatal("real HTTP1 reply failure changed its existing typed/unknown disposition")
			}
			checkpoint := ciReadCheckpoint(t, f.f.c, owner.ID)
			if !checkpoint.Uploads[0].Started || checkpoint.Uploads[0].Token == "" || checkpoint.Uploads[0].Complete || checkpoint.DatasetCreateStarted || checkpoint.CreateAcknowledged {
				t.Fatal("incomplete PUT lost its original retained checkpoint")
			}
			beforeReplay := diagnostic.String()
			if !strings.Contains(beforeReplay, "http_response_received=false http_status=0") || !strings.Contains(beforeReplay, "finish_committed=true") {
				t.Fatal("real reply failure did not retain no-response and committed-finish diagnostics")
			}
			replayed, replayErr := f.advance(t, setup)
			if !managedCPUCommittedPending(replayErr) || replayed.Phase != ManagedStaging || !reflect.DeepEqual(checkpoint, ciReadCheckpoint(t, f.f.c, owner.ID)) || f.starts.Load() != 1 || f.puts.Load() != 1 || f.creates.Load() != 0 || f.inspections.Load() != 0 || diagnostic.String() != beforeReplay {
				t.Fatal("unknown PUT replay caused an effect/probe or duplicate diagnostics")
			}
			for _, forbidden := range []string{f.server.URL, "synthetic-token", "/upload/", tc.wire} {
				if forbidden != "" && strings.Contains(beforeReplay, forbidden) {
					t.Fatal("diagnostic exposed synthetic capability or raw remote reply")
				}
			}
			t.Logf("command_http1_tls13=true alpn_empty=true full_source=true http_response=false do_error=%t eof_qualified=%t source_error=%t file_close_error=%t response_close_error=%t committed_pending=%t eof_identity=%t unexpected_eof_identity=%t original_checkpoint_no_replay=true", put.DoError, put.EOFQualified, put.SourceError, put.FileCloseError, put.ResponseCloseError, managedCPUCommittedPending(err), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF))
		})
	}
}
