package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptrace"
	"net/textproto"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/controller/kaggle"
)

func TestCPUInputOwnedTransportCommittedBoundary(t *testing.T) {
	for _, mode := range []string{"partial-status", "invalid-status", "plain", "decorated", "trace-local", "cancel-SQL", "stale-finish", "commit-failure"} {
		t.Run(mode, func(t *testing.T) {
			f := ciNew(t)
			private := errors.New("PRIVATE local trace failure")
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			var traceCalls atomic.Int64
			wireDone := make(chan struct{})
			baseSetup := ciCommandTransport(t, f, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ciCommandProtocol(t, r)
				if r.Method != http.MethodPut {
					f.serveInput(w, r)
					return
				}
				defer close(wireDone)
				f.puts.Add(1)
				claimed, _, ok := f.stageState()
				read, readErr := io.Copy(io.Discard, r.Body)
				if !ok || readErr != nil || read != f.manifest.Files[0].Artifact.Size || r.Header.Get("Authorization") != "" {
					t.Error("owned PUT lacked original source/claim authority")
				}
				switch mode {
				case "trace-local":
					w.WriteHeader(http.StatusEarlyHints)
					w.WriteHeader(http.StatusOK)
					return
				case "cancel-SQL":
					cancel(sql.ErrTxDone)
				case "stale-finish":
					if _, err := f.f.c.managedFinish(context.Background(), claimed, nil, nil); err != nil {
						t.Error("synthetic prior finish failed")
					}
				case "commit-failure":
					_, err := f.f.c.db.Exec(`CREATE TABLE owned_put_commit_failure(owner TEXT REFERENCES managed_sessions(id) DEFERRABLE INITIALLY DEFERRED); CREATE TRIGGER owned_put_fail_finish AFTER UPDATE ON managed_sessions BEGIN INSERT INTO owned_put_commit_failure VALUES('missing-owner'); END;`)
					if err != nil {
						t.Error("synthetic deferred commit fault failed")
					}
				}
				conn, buffered, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error("synthetic connection ownership failed")
					return
				}
				defer conn.Close()
				wire := "HTTP/1.1"
				if mode == "invalid-status" {
					wire = "HTTP/1.1 xyz synthetic\r\n\r\n"
				}
				_, _ = buffered.WriteString(wire)
				_ = buffered.Flush()
			}))
			ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: f.server.Certificate().Raw})
			client, closeClient, err := kaggle.NewCPUHTTPClient(ca, 5*time.Second)
			if err != nil || client.Timeout != 5*time.Second {
				t.Fatal("actual command factory failed")
			}
			t.Cleanup(closeClient)
			if mode == "trace-local" {
				ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{Got1xxResponse: func(int, textproto.MIMEHeader) error {
					traceCalls.Add(1)
					return private
				}})
			}
			setup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, source *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				cfg, err := baseSetup(ctx, owner, plan, source)
				if mode != "plain" {
					cfg.Client = client
				}
				if mode == "decorated" {
					copy := *client
					base := client.Transport
					copy.Transport = ciRoundTrip(func(r *http.Request) (*http.Response, error) { return base.RoundTrip(r) })
					cfg.Client = &copy
				}
				return cfg, err
			}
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
			case <-time.After(5 * time.Second):
				t.Fatal("owned wire fixture did not join")
			}
			wantPending := mode == "partial-status" || mode == "invalid-status"
			wantOrigin := wantPending || mode == "stale-finish" || mode == "commit-failure"
			var origin *kaggle.CPUInputPUTTransportError
			var put *kaggle.CPUInputPUTError
			if err == nil || !errors.As(err, &put) || errors.As(err, &origin) != wantOrigin || managedCPUCommittedPending(err) != wantPending || !put.DoError || put.EOFQualified || put.SourceError || put.FileCloseError || put.ResponseCloseError {
				t.Fatal("owned transport origin lost its exact expected/fatal finish boundary")
			}
			if origin != nil && managedCPUExpectedCause(origin.Unwrap()) {
				t.Fatal("private intermediate provenance became globally operational")
			}
			if mode == "trace-local" && (traceCalls.Load() != 1 || !errors.Is(err, private) || ctx.Err() != nil) {
				t.Fatal("trace callback was stripped, suppressed or made operational")
			}
			if mode == "cancel-SQL" && (!errors.Is(err, sql.ErrTxDone) || managedCPUExpectedCause(err)) {
				t.Fatal("caller-local SQL cancellation cause was made operational")
			}
			if mode == "stale-finish" && !errors.Is(err, ErrManagedInvalid) {
				t.Fatal("positive transport origin concealed stale metadata authority")
			}
			if mode == "commit-failure" {
				// This deliberately failed deferred-constraint COMMIT leaves the
				// fixture transaction open. Production reports fatal and does not
				// replay it. Release only this synthetic fault before inspection.
				if _, rollbackErr := f.f.c.db.Exec("ROLLBACK"); rollbackErr != nil {
					t.Fatal("synthetic failed-commit rollback failed")
				}
			}
			for _, fatal := range []error{sql.ErrTxDone, ErrManagedInvalid, private, &kaggle.CPUInputLocalError{}, &kaggle.CPUResponseCloseError{}} {
				if managedCPUExpectedCause(errors.Join(err, context.Canceled, fatal)) || managedCPUCommittedPending(errors.Join(err, fatal)) {
					t.Fatal("transport origin concealed an outer fatal cause")
				}
			}
			if owner.ID != f.owner.ID || owner.Phase != ManagedStaging || !owner.SlotHeld || owner.PreparedSource != nil || f.starts.Load() != 1 || f.puts.Load() != 1 || f.creates.Load() != 0 || f.inspections.Load() != 0 {
				t.Fatal("owner/claim/rights or one-shot effect boundary changed")
			}
			checkpoint := ciReadCheckpoint(t, f.f.c, owner.ID)
			if !checkpoint.Uploads[0].Started || checkpoint.Uploads[0].Token == "" || checkpoint.Uploads[0].Complete || checkpoint.DatasetCreateStarted || checkpoint.CreateAcknowledged {
				t.Fatal("owned upload uncertainty lost its original held checkpoint")
			}
			if mode != "commit-failure" {
				beforeReplay := diagnostic.String()
				replayed, replayErr := f.advance(t, setup)
				if !managedCPUCommittedPending(replayErr) || replayed.Phase != ManagedStaging || f.starts.Load() != 1 || f.puts.Load() != 1 || f.creates.Load() != 0 || f.inspections.Load() != 0 || !reflect.DeepEqual(checkpoint, ciReadCheckpoint(t, f.f.c, owner.ID)) || diagnostic.String() != beforeReplay {
					t.Fatal("fresh original claim repeated/probed upload or changed checkpoint")
				}
			}
			if wantPending {
				msDue(t, f.f.c, f.owner.ID)
				claimed, _, claimErr := f.f.c.managedClaimKind(context.Background(), fixedCPUPlannedKind)
				if claimErr != nil {
					t.Fatal("synthetic rejected-proposal claim failed")
				}
				_, rejectedErr := f.f.c.managedFinish(context.Background(), claimed, func(*ManagedSession) error { return sql.ErrTxDone }, err)
				if !errors.Is(rejectedErr, sql.ErrTxDone) || !errors.As(rejectedErr, &origin) || managedCPUCommittedPending(rejectedErr) {
					t.Fatal("positive origin concealed an explicitly rejected owner proposal")
				}
			}
			if strings.Contains(diagnostic.String(), "PRIVATE") || strings.Contains(diagnostic.String(), f.server.URL) || strings.Contains(diagnostic.String(), "synthetic-token") {
				t.Fatal("owned transport diagnostics exposed a private cause/capability")
			}
			t.Logf("command_timeout_positive=true http1_tls13_alpn_empty=true full_source=true qualified_origin=%t committed_pending=%t original_unknown_put_held=true", wantOrigin, wantPending)
		})
	}
}
