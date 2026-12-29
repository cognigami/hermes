package kaggle

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

// Error text intentionally contains a fake capability. The diagnostic must use
// only typed facts, while preserving this original cause and its joined sibling.
type cpuDiagnosticTimeout struct{ cause error }

func (e *cpuDiagnosticTimeout) Error() string {
	return "timeout at https://upload.synthetic.invalid/PRIVATE-CAPABILITY-SENTINEL?token=PRIVATE-TOKEN-SENTINEL"
}
func (e *cpuDiagnosticTimeout) Unwrap() error   { return e.cause }
func (e *cpuDiagnosticTimeout) Timeout() bool   { return true }
func (e *cpuDiagnosticTimeout) Temporary() bool { return false }

func TestCPUInputPUTDiagnosticFactsAndNoReplayEffects(t *testing.T) {
	// These subtests deliberately do not run in parallel: they capture and
	// restore the existing Go logger, not a new product callback or registry.
	for _, mode := range []string{"timeout-live-context", "canceled-context", "http-response", "full-eof", "eof-file-close", "full-source-error", "generic-zero"} {
		t.Run(mode, func(t *testing.T) {
			f := cpuStageNew(t)
			var output bytes.Buffer
			oldWriter, oldFlags, oldPrefix := log.Writer(), log.Flags(), log.Prefix()
			log.SetOutput(&output)
			log.SetFlags(0)
			log.SetPrefix("")
			t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags); log.SetPrefix(oldPrefix) })
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			independent := errors.New("PRIVATE-INDEPENDENT-SENTINEL")
			timeout := &cpuDiagnosticTimeout{cause: errors.Join(context.DeadlineExceeded, independent)}
			cfg := f.config()
			base := cfg.Client.Transport
			putCalls := 0
			consumed := int64(1)
			cfg.Client.Transport = cpuInputRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodPut {
					return base.RoundTrip(r)
				}
				putCalls++
				f.mu.Lock()
				f.puts[0]++
				checkpoint := f.journal.Clone()
				f.mu.Unlock()
				if !checkpoint.Uploads[0].Started || checkpoint.Uploads[0].Token == "" || checkpoint.Uploads[0].Complete || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
					t.Error("diagnostic fixture bypassed original one-shot upload guards")
				}
				if mode == "generic-zero" {
					consumed = 0
					r.Body.Close()
					return nil, independent
				}
				if mode == "full-eof" || mode == "eof-file-close" || mode == "full-source-error" {
					if mode == "full-source-error" {
						r.Body.(*cpuInputBody).source = &cpuInputFinalErrorReader{data: f.data[f.manifest.Files[0].Artifact.Digest], err: independent}
					}
					var readErr error
					consumed, readErr = io.Copy(io.Discard, r.Body)
					if (readErr != nil) != (mode == "full-source-error") {
						t.Error("unexpected injected source-read outcome")
					}
					r.Body.Close()
					if mode == "eof-file-close" {
						if err := f.opened[0].Close(); err != nil {
							t.Error("fixture could not inject independent file-close failure")
						}
					}
					return nil, io.EOF
				}
				if mode == "http-response" {
					var err error
					consumed, err = io.Copy(io.Discard, r.Body)
					if err != nil {
						t.Error(err)
					}
					r.Body.Close()
					return &http.Response{StatusCode: 500, Header: make(http.Header), Body: cpuStageCloseBody{ReadCloser: io.NopCloser(strings.NewReader("PRIVATE-RESPONSE-BODY-SENTINEL")), err: independent}}, nil
				}
				if _, err := io.CopyN(io.Discard, r.Body, consumed); err != nil {
					t.Error(err)
				}
				r.Body.Close()
				if mode == "canceled-context" {
					cancel()
					return nil, errors.Join(context.Canceled, independent)
				}
				return nil, timeout
			})
			p, err := NewCPUHTTP(cfg)
			if err != nil {
				t.Fatal(err)
			}
			result, err := p.Stage(ctx, f.plan)
			wantIndependent := mode != "full-eof" && mode != "eof-file-close"
			if !errors.Is(err, ErrCPUInputUnresolved) || errors.Is(err, independent) != wantIndependent || result.Ready || result.Input != nil || putCalls != 1 {
				t.Fatal("diagnostic changed failure/independent-cause or effect outcome")
			}
			var remote *CPUHTTPError
			if mode == "http-response" {
				if !errors.As(err, &remote) || remote.Status != 500 {
					t.Fatal("diagnostic dropped the actual HTTP status")
				}
			} else {
				if errors.As(err, &remote) {
					t.Fatal("transport failure fabricated an HTTP response")
				}
				if mode == "timeout-live-context" {
					var original *cpuDiagnosticTimeout
					var network net.Error
					if !errors.As(err, &original) || original != timeout || !errors.As(err, &network) || !network.Timeout() || !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
						t.Fatal("diagnostic lost timeout provenance or pretended original context expired")
					}
				} else if mode == "canceled-context" && (!errors.Is(err, context.Canceled) || ctx.Err() != context.Canceled) {
					t.Fatal("diagnostic lost actual cancellation provenance")
				}
			}
			status := 0
			received, timedOut, canceled, deadline, ctxCanceled := false, false, false, false, false
			switch mode {
			case "timeout-live-context":
				timedOut = true
				deadline = true
			case "canceled-context":
				canceled = true
				ctxCanceled = true
			case "http-response":
				status = 500
				received = true
			}
			doError, eofQualified := mode != "http-response", mode == "full-eof" || mode == "eof-file-close"
			sourceError, fileCloseError, responseCloseError := mode == "full-source-error", mode == "eof-file-close", mode == "http-response"
			var facts *CPUInputPUTError
			if !errors.As(err, &facts) || facts.DoError != doError || facts.EOFQualified != eofQualified || facts.SourceError != sourceError || facts.FileCloseError != fileCloseError || facts.ResponseCloseError != responseCloseError {
				t.Fatal("failed PUT did not carry its exact post-cleanup diagnostic facts")
			}
			want := fmt.Sprintf("operation=input_upload_put http_response_received=%t http_status=%d source_bytes_read=%d source_bytes_expected=%d net_error_timeout=%t canceled=%t deadline_exceeded=%t context_canceled=%t context_deadline_exceeded=false do_error=%t eof_qualified=%t source_error=%t file_close_error=%t response_close_error=%t\n", received, status, consumed, f.manifest.Files[0].Artifact.Size, timedOut, canceled, deadline, ctxCanceled, doError, eofQualified, sourceError, fileCloseError, responseCloseError)
			if output.String() != want || output.Len() > 768 {
				t.Fatal("diagnostic was not the exact single static-format numeric/boolean event")
			}
			for _, secret := range []string{"PRIVATE-", "https://", f.server.URL, "/upload/", "SYNTHETIC-TOKEN-", "catalog-file"} {
				if strings.Contains(output.String(), secret) || strings.Contains(err.Error(), secret) {
					t.Fatal("diagnostic/error exposed a capability, target, path, body or raw error")
				}
			}
			state := f.state()
			if !state.Uploads[0].Started || state.Uploads[0].Token == "" || state.Uploads[0].Complete || state.DatasetCreateStarted || state.CreateAcknowledged || f.starts[0] != 1 || f.creates != 0 || f.inspections != 0 {
				t.Fatal("failure diagnostic invented completion or dataset effects")
			}
			starts, puts := append([]int(nil), f.starts...), append([]int(nil), f.puts...)
			saves := f.saves
			// Fresh provider over the protected started/incomplete checkpoint:
			// no new PUT, Start, Create, journal save, inspection or diagnostic.
			replay, replayErr := f.stage()
			if replayErr != ErrCPUInputUnresolved || replay.Ready || replay.Input != nil || putCalls != 1 || !reflect.DeepEqual(starts, f.starts) || !reflect.DeepEqual(puts, f.puts) || f.creates != 0 || f.inspections != 0 || f.saves != saves || !reflect.DeepEqual(state, f.state()) || output.String() != want {
				t.Fatal("bare checkpoint replay logged again or repeated/changed an effect")
			}
			cpuStageAssertClosed(t, f)
		})
	}
}

func TestCPUInputPUTDiagnosticDoesNotLogWithoutFailedPUT(t *testing.T) {
	for _, mode := range []string{"", "start-ambiguous"} {
		t.Run("mode="+mode, func(t *testing.T) {
			f := cpuStageNew(t)
			f.mode = mode
			var output bytes.Buffer
			oldWriter, oldFlags, oldPrefix := log.Writer(), log.Flags(), log.Prefix()
			log.SetOutput(&output)
			log.SetFlags(0)
			log.SetPrefix("")
			t.Cleanup(func() { log.SetOutput(oldWriter); log.SetFlags(oldFlags); log.SetPrefix(oldPrefix) })
			result, err := f.stage()
			if mode == "" && (err != nil || !result.Ready) {
				t.Fatal("successful input staging changed", err)
			}
			if mode != "" && (!errors.Is(err, ErrCPUInputUnresolved) || result.Ready || f.puts[0] != 0) {
				t.Fatal("pre-PUT unknown outcome changed", err)
			}
			if output.Len() != 0 {
				t.Fatal("diagnostic emitted without a failed one-shot PUT")
			}
			cpuStageAssertClosed(t, f)
		})
	}
}
