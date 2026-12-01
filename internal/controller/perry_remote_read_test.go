package controller

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

type perryControllerReadFailure struct{ err error }

func (r perryControllerReadFailure) Read([]byte) (int, error) { return 0, r.err }

type perryControllerBody struct {
	io.Reader
	closeErr error
}

func (b *perryControllerBody) Close() error { return b.closeErr }

type perryControllerTimeout struct{}

func (perryControllerTimeout) Error() string   { return "synthetic-private-transport-marker" }
func (perryControllerTimeout) Timeout() bool   { return true }
func (perryControllerTimeout) Temporary() bool { return true }
func perryControllerProvider(t *testing.T, f *cmFixture, reader io.Reader, closeErr error) *kaggle.CPUHTTP {
	t.Helper()
	cfg, err := f.setup(context.Background(), f.owner, f.plan, nil)
	if err != nil {
		t.Fatal("synthetic configuration failed")
	}
	cfg.Client = &http.Client{Transport: cmRoundTripper(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: &perryControllerBody{Reader: reader, closeErr: closeErr}}, nil
	})}
	p, err := kaggle.NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal("synthetic provider construction failed")
	}
	return p
}
func TestPerryRemoteReadClassificationKeepsLocalAndMixedFailuresFatal(t *testing.T) {
	for _, kind := range []string{"actual-read", "decode-clean-eof", "complete-malformed", "mixed-sql-read", "independent-close"} {
		t.Run(kind, func(t *testing.T) {
			f := cmNew(t)
			var reader io.Reader = io.MultiReader(strings.NewReader(`{"status":`), perryControllerReadFailure{io.ErrUnexpectedEOF})
			var closeErr error
			if kind == "decode-clean-eof" {
				reader = strings.NewReader(`{"status":`)
			}
			if kind == "complete-malformed" {
				reader = strings.NewReader(`{"status":]}`)
			}
			if kind == "mixed-sql-read" {
				reader = perryControllerReadFailure{errors.Join(io.ErrUnexpectedEOF, sql.ErrTxDone)}
			}
			independent := errors.New("independent response cleanup failure")
			if kind == "independent-close" {
				closeErr = independent
			}
			p := perryControllerProvider(t, f, reader, closeErr)
			_, err := p.Status(context.Background(), kaggle.Ref{Owner: "owner", Slug: "private-managed", Version: 7, Private: true})
			expected := kind == "actual-read" || kind == "decode-clean-eof"
			if err == nil || managedCPUExpectedCause(err) != expected {
				t.Fatal("remote read classification crossed local/fatal boundary")
			}
			if kind == "mixed-sql-read" && !errors.Is(err, sql.ErrTxDone) {
				t.Fatal("independent SQL identity lost")
			}
			if kind == "independent-close" && !errors.Is(err, independent) {
				t.Fatal("independent close identity lost")
			}
			if expected {
				if managedCPUExpectedCause(errors.Join(err, sql.ErrTxDone)) || managedCPUExpectedCause(errors.Join(err, context.Canceled, independent)) {
					t.Fatal("outer mixed fatal branch was hidden")
				}
			}
		})
	}
	if managedCPUExpectedCause(io.ErrUnexpectedEOF) || managedCPUExpectedCause(io.EOF) || managedCPUExpectedCause(errors.Join(context.Canceled, io.ErrUnexpectedEOF)) {
		t.Fatal("local EOF became a provider retry rule")
	}
}
func TestPerryDownloadFailureCannotLeakIntoManagedPublicError(t *testing.T) {
	for _, kind := range []string{"timeout", "cancel", "mixed-fatal"} {
		t.Run(kind, func(t *testing.T) {
			f := cmNew(t)
			f.correlate.Store(1)
			for step := 0; step < 3; step++ {
				if _, err := cmAdvance(t, f.f.c, f, f.setup, f.f.c.CollectManagedOutputs); err != nil {
					t.Fatal("synthetic owner setup failed")
				}
			}
			f.mu.Lock()
			f.names = []string{"compact/bundle.json"}
			f.files[f.names[0]] = encoded(f.env)
			f.mu.Unlock()
			marker := "synthetic-private-capability-marker"
			capability := url.URL{Scheme: "https", Host: "download.invalid", Path: "/" + marker, RawQuery: "access=" + marker}
			var cause error = perryControllerTimeout{}
			independent := errors.New("independent local failure")
			if kind == "cancel" {
				cause = context.Canceled
			}
			if kind == "mixed-fatal" {
				cause = errors.Join(cause, independent)
			}
			original := &url.Error{Op: "Get", URL: capability.String(), Err: cause}
			setup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				cfg, err := f.setup(ctx, owner, plan, pinned)
				if err != nil {
					return cfg, err
				}
				client := *cfg.Client
				base := client.Transport
				client.Transport = cmRoundTripper(func(r *http.Request) (*http.Response, error) {
					if r.Method == http.MethodGet {
						return nil, original
					}
					return base.RoundTrip(r)
				})
				cfg.Client = &client
				return cfg, nil
			}
			owner, err := cmAdvance(t, f.f.c, f, setup, f.f.c.CollectManagedOutputs)
			if err == nil || !errors.Is(err, original) {
				t.Fatal("download transport cause was stripped")
			}
			var structured *url.Error
			if !errors.As(err, &structured) {
				t.Fatal("structured transport error unavailable")
			}
			if kind == "timeout" {
				var timeout net.Error
				if !errors.As(err, &timeout) || !timeout.Timeout() {
					t.Fatal("timeout classification lost")
				}
			}
			if managedCPUCommittedPending(err) != (kind != "mixed-fatal") {
				t.Fatal("download privacy wrapper changed fatal/expected policy")
			}
			projection, _ := json.Marshal(owner)
			if owner.LastError == "" || strings.Contains(string(projection), marker) || strings.Contains(owner.LastError, capability.Host) || strings.Contains(err.Error(), marker) {
				t.Fatal("managed public projection contains capability details")
			}
			if kind == "mixed-fatal" && !errors.Is(err, independent) {
				t.Fatal("independent transport sibling was lost")
			}
		})
	}
}
func TestPerryRemoteCollectionKeepsGoodAckAndOtherOwnerHealthy(t *testing.T) {
	for _, incomplete := range []string{"actual-read", "clean-eof"} {
		t.Run(incomplete, func(t *testing.T) {
			f := cmNew(t)
			f.correlate.Store(1)
			c := f.f.c
			for step := 0; step < 3; step++ {
				if _, err := cmAdvance(t, c, f, f.setup, c.CollectManagedOutputs); err != nil {
					t.Fatal("synthetic owner setup failed")
				}
			}
			f.mu.Lock()
			for _, member := range f.env.Bundle.Members {
				candidate, body := singleCandidate(*member.Work.Assignment, member.Work.Units[0])
				digest, _ := contracts.Digest(candidate)
				report := contracts.CandidateReport{Receipt: finiteReceipt(*member.Work.Assignment, "remote-read-candidate"), Candidate: candidate}
				name := "compact/candidates/" + digest + ".json"
				f.names = append(f.names, name)
				f.files[name] = encoded(report)
				f.files["compact/blobs/"+candidate.Files[0].Artifact.Digest] = body
			}
			badName := f.names[1]
			f.mu.Unlock()
			setup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				cfg, err := f.setup(ctx, owner, plan, pinned)
				if err != nil {
					return cfg, err
				}
				client := *cfg.Client
				base := client.Transport
				client.Transport = cmRoundTripper(func(r *http.Request) (*http.Response, error) {
					response, err := base.RoundTrip(r)
					if err == nil && r.Method == http.MethodGet && r.URL.Query().Get("name") == badName {
						response.Body.Close()
						var body io.Reader = strings.NewReader(`{"candidate":`)
						if incomplete == "actual-read" {
							body = io.MultiReader(body, perryControllerReadFailure{io.ErrUnexpectedEOF})
						}
						response.Body = &perryControllerBody{Reader: body}
					}
					return response, err
				})
				cfg.Client = &client
				return cfg, nil
			}
			owner, err := cmAdvance(t, c, f, setup, c.CollectManagedOutputs)
			if err == nil || !managedCPUCommittedPending(err) || owner.SlotHeld || !owner.ExecutionTerminal || owner.CollectionComplete || owner.Cursor != "" || owner.Execution == nil || owner.Execution.Version != 7 {
				t.Fatal("remote metadata recovery changed qualified execution release or collection progress")
			}
			ack, err := c.FiniteAcknowledgment(context.Background(), f.env.BundleDigest)
			if err != nil || finiteRawCount(ack) != 1 {
				t.Fatal("earlier genuine raw ACK was discarded")
			}
			if f.blobReads.Load() != 1 {
				t.Fatal("good canonical blob was not published exactly once")
			}
			// Another independently configured synthetic owner uses this same controller.
			healthy := cmNew(t)
			healthy.correlate.Store(1)
			fcSubmit(t, c, "healthy-after-remote-read", nil)
			request := f.f.request
			request.RequestID = "healthy-after-remote-read"
			request.BundleID = "healthy-after-remote-read"
			next, err := c.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, request)
			if err != nil {
				t.Fatal("healthy synthetic owner could not be planned")
			}
			healthySetup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				cfg, err := healthy.setup(ctx, owner, plan, pinned)
				if err != nil {
					return cfg, err
				}
				input := healthy.input
				input.BundleDigest = plan.Bundle.BundleDigest
				input.Inventory = plan.Bundle.Bundle.Blobs
				input.ProfileDigest, _ = contracts.Digest(plan.Bundle.Bundle.KaggleCPU.Profile)
				cfg.QualifiedInput = &input
				if pinned != nil {
					cfg.Source = *pinned
				} else {
					binding, e := kaggle.CPUInputBinding(plan, input, owner.SubmissionKey)
					if e != nil {
						return cfg, e
					}
					binding.PublicationPrefix = "compact"
					cfg.Source, err = kaggle.BindCPUPreparedSource(binding, "# inert synthetic source, never executed\n")
				}
				return cfg, err
			}
			for step := 0; step < 2; step++ {
				msDue(t, c, next.ID)
				next, err = c.advanceKaggleCPUOwner(context.Background(), next.ID, healthySetup, c.CollectManagedOutputs)
				if err != nil {
					t.Fatal("another owner was stopped by the first owner's remote read")
				}
			}
			if next.Execution == nil || next.Execution.Version != 7 || healthy.saves.Load() != 1 {
				t.Fatal("healthy owner did not progress independently")
			}
			retained, err := c.FiniteAcknowledgment(context.Background(), f.env.BundleDigest)
			if err != nil || finiteRawCount(retained) != 1 {
				t.Fatal("healthy owner processing discarded prior ACK")
			}
		})
	}
}
