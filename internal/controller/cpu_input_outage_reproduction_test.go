package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"hermes/internal/controller/kaggle"
	"hermes/internal/platform"
)

// Full-source transport EOF remains unresolved without stopping the standing
// service. Local/unknown siblings stay fatal. These fake transports do not
// identify the live incident's masked cause or qualify upload replay.
func TestCPUInputOutageReproduction(t *testing.T) {
	scratch := os.Getenv("HERMES_TEST_CPU_INPUT_OUTAGE_TMPDIR")
	if scratch != "" {
		// just's dotenv loader need not override an inherited OS TMPDIR.
		t.Setenv("TMPDIR", scratch)
	}
	t.Logf("GOMAXPROCS=%d GOFLAGS=%q", runtime.GOMAXPROCS(0), os.Getenv("GOFLAGS"))
	for _, tc := range []struct {
		name       string
		transport  error
		closeError bool
		closeCause error
		cancelPUT  bool
		pending    bool
	}{
		{name: "EOF", transport: io.EOF, pending: true},
		{name: "UnexpectedEOF", transport: io.ErrUnexpectedEOF, pending: true},
		{name: "EOF-unknown-sibling", transport: errors.Join(io.EOF, errors.New("synthetic independent failure"))},
		{name: "HTTP503-pending-control", pending: true},
		{name: "HTTP503-independent-close-failure", closeError: true},
		{name: "HTTP503-close-canceled", closeError: true, closeCause: context.Canceled},
		{name: "original-context-canceled", transport: context.Canceled, cancelPUT: true, pending: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := ciNew(t)
			inScratch := scratch != "" && strings.HasPrefix(f.f.cfg.Root, scratch+string(os.PathSeparator))
			if scratch != "" && !inScratch {
				t.Fatal("synthetic fixture escaped the explicitly owned scratch root")
			}
			// Reuse only synthetic catalog/runtime metadata; nothing executes.
			// Issue a real standing owner, separate from ciNew's fixed owner.
			fcSubmit(t, f.f.c, "input-outage-standing", nil)
			request := standingCPURequest()
			request.StopAfterMillis = 10000
			request.TerminateAfterMillis = 20000
			request.HandoffAfterMillis = 30000
			owner, err := f.f.c.IssueStandingKaggleCPU(context.Background(), ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, request)
			if err != nil {
				t.Fatal(err)
			}
			f.owner = owner
			f.env, err = f.f.c.FiniteBundle(context.Background(), owner.BundleID)
			if err != nil {
				t.Fatal(err)
			}
			f.plan = kaggle.StagePlan{Key: owner.StageKey, Bundle: f.env, WorkersPerSession: owner.WorkersPerSession}
			f.manifest, err = kaggle.BuildCPUInputManifest(f.plan, f.f.runtime.Executable)
			if err != nil {
				t.Fatal(err)
			}
			msDue(t, f.f.c, owner.ID)

			var diagnostic bytes.Buffer
			writer, flags, prefix := log.Writer(), log.Flags(), log.Prefix()
			log.SetOutput(&diagnostic)
			log.SetFlags(0)
			log.SetPrefix("")
			t.Cleanup(func() { log.SetOutput(writer); log.SetFlags(flags); log.SetPrefix(prefix) })

			var cleanupFailure error = errors.New("synthetic independent response-close failure")
			if tc.closeCause != nil {
				cleanupFailure = tc.closeCause
			}
			var consumed int64
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			setup := func(ctx context.Context, current ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				cfg, err := f.setup(ctx, current, plan, pinned)
				if err != nil {
					return cfg, err
				}
				client := *cfg.Client
				base := client.Transport
				client.Transport = ciRoundTrip(func(r *http.Request) (*http.Response, error) {
					if r.Method != http.MethodPut {
						return base.RoundTrip(r)
					}
					f.puts.Add(1)
					if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.Context().Err() != nil {
						t.Error("PUT had credentials or an already canceled context")
					}
					var readErr error
					consumed, readErr = io.Copy(io.Discard, r.Body)
					if readErr != nil || consumed != r.ContentLength {
						t.Error("fake transport did not consume the complete authorized source")
					}
					if err := r.Body.Close(); err != nil {
						t.Error("request body close failed")
					}
					if tc.cancelPUT {
						cancel()
					}
					if tc.transport != nil {
						return nil, tc.transport
					}
					body := io.NopCloser(strings.NewReader(""))
					if tc.closeError {
						body = ciCloseFailure{ReadCloser: body, failure: cleanupFailure}
					}
					return &http.Response{StatusCode: 503, Header: make(http.Header), Body: body}, nil
				})
				cfg.Client = &client
				return cfg, nil
			}

			// One actual standing-service turn. A long cadence prevents a second
			// claim; only the pending control should wait for this test deadline.
			serviceErr := f.f.c.RunStandingKaggleCPUSessions(ctx, request.ServiceID, setup, time.Hour)
			if tc.pending {
				want := context.DeadlineExceeded
				if tc.cancelPUT {
					want = context.Canceled
				}
				if serviceErr != want || ctx.Err() != want {
					t.Fatal("expected operational failure did not keep standing service alive until test cancellation")
				}
				if tc.cancelPUT && !platform.IsPureCancellation(serviceErr) {
					t.Fatal("normal original-context cancellation was not recognized by command filters")
				}
			} else {
				if ctx.Err() != nil || !errors.Is(serviceErr, kaggle.ErrCPUInputUnresolved) || managedCPUCommittedPending(serviceErr) || platform.IsPureCancellation(serviceErr) {
					t.Fatal("expected premature unresolved standing-service exit was not reproduced")
				}
				if tc.transport != nil && !errors.Is(serviceErr, tc.transport) {
					t.Fatal("transport cause was lost")
				}
				if tc.closeError && !errors.Is(serviceErr, cleanupFailure) {
					t.Fatal("independent cleanup cause was lost")
				}
			}
			status := 503
			if tc.transport != nil {
				status = 0
			}
			canceled := tc.cancelPUT || tc.closeError && errors.Is(cleanupFailure, context.Canceled)
			want := fmt.Sprintf("operation=input_upload_put http_response_received=%t http_status=%d source_bytes_read=%d source_bytes_expected=%d net_error_timeout=false canceled=%t deadline_exceeded=false context_canceled=%t context_deadline_exceeded=false\n", status != 0, status, consumed, f.manifest.Files[0].Artifact.Size, canceled, tc.cancelPUT)
			if diagnostic.String() != want || consumed != f.manifest.Files[0].Artifact.Size {
				t.Fatal("one-shot diagnostic did not match source/status and original-context outcome")
			}
			stored, err := f.f.c.ManagedSession(context.Background(), owner.ID)
			if err != nil || stored.Phase != ManagedStaging || stored.ActiveInstance != "" || stored.OperationRevision != 1 || stored.Input != nil || stored.PreparedSource != nil || stored.LastError != kaggle.ErrCPUInputUnresolved.Error()+"\nCPU input API operation failed" {
				t.Fatal("staging owner finish was not committed with the masked unresolved error")
			}
			checkpoint := ciReadCheckpoint(t, f.f.c, owner.ID)
			if !checkpoint.Uploads[0].Started || checkpoint.Uploads[0].Token == "" || checkpoint.Uploads[0].Complete || checkpoint.DatasetCreateStarted || checkpoint.CreateAcknowledged {
				t.Fatal("unknown PUT was not retained as started and incomplete")
			}
			// Fresh provider snapshot over the original protected checkpoint:
			// its bare unresolved error is pending, without repeating/probing IO.
			msDue(t, f.f.c, owner.ID)
			replayed, replayErr := f.f.c.AdvanceStandingKaggleCPUSession(context.Background(), request.ServiceID, setup)
			if !managedCPUCommittedPending(replayErr) || !errors.Is(replayErr, kaggle.ErrCPUInputUnresolved) || replayed.Phase != ManagedStaging || !reflect.DeepEqual(checkpoint, ciReadCheckpoint(t, f.f.c, owner.ID)) || f.starts.Load() != 1 || f.puts.Load() != 1 || f.creates.Load() != 0 || f.inspections.Load() != 0 || diagnostic.String() != want {
				t.Fatal("fresh snapshot repeated/probed an unknown effect or changed its checkpoint")
			}
			t.Logf("full_source=%d/%d http_status=%d finish_committed=true standing_unexpected_exit=%t fresh_checkpoint_pending_without_replay=true fixture_under_owned_scratch=%t", consumed, f.manifest.Files[0].Artifact.Size, status, !tc.pending, inScratch)
		})
	}
}
