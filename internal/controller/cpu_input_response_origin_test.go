package controller

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/controller/kaggle"
)

// Use the command's real transport settings, including its existing ALPN
// behavior, while trusting only this loopback fixture's certificate.
func ciCommandTransport(t *testing.T, f *ciFixture, handler http.Handler) ManagedCPUSetup {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.EnableHTTP2 = true
	server.StartTLS()
	f.server = server
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}}
	t.Cleanup(transport.CloseIdleConnections)
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	return func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		cfg, err := f.setup(ctx, owner, plan, pinned)
		cfg.Client = client
		return cfg, err
	}
}

func ciCommandProtocol(t *testing.T, r *http.Request) {
	t.Helper()
	if r.ProtoMajor != 1 || r.TLS == nil || r.TLS.Version != tls.VersionTLS13 || r.TLS.NegotiatedProtocol != "" {
		t.Error("command-equivalent transport negotiated a different protocol")
	}
}

func TestCPUInputResponseOriginCommittedDispositionAndOriginalRecovery(t *testing.T) {
	for _, method := range []string{"StartBlobUpload", "CreateDataset", "GetDataset", "GetDatasetStatus", "ListDatasetFiles"} {
		for _, mode := range []string{"empty", "malformed"} {
			t.Run(method+"/"+mode, func(t *testing.T) {
				f := ciNew(t)
				var intercepted atomic.Int64
				var fail atomic.Bool
				fail.Store(true)
				setup := ciCommandTransport(t, f, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					ciCommandProtocol(t, r)
					if !fail.Load() || !strings.HasSuffix(r.URL.Path, "/"+method) {
						f.serveInput(w, r)
						return
					}
					intercepted.Add(1)
					_, _ = io.Copy(io.Discard, r.Body)
					if method == "StartBlobUpload" {
						f.starts.Add(1)
					} else if method == "CreateDataset" {
						f.creates.Add(1)
					} else {
						f.inspections.Add(1)
					}
					if mode == "malformed" {
						_, _ = io.WriteString(w, `{"status":]}`)
					} else {
						w.WriteHeader(http.StatusOK)
					}
				}))
				owner, err := f.advance(t, setup)
				wantPending := mode == "empty"
				var remote *kaggle.CPUResponseReadError
				if err == nil || !errors.Is(err, kaggle.ErrCPUInputUnresolved) || errors.As(err, &remote) != wantPending || managedCPUCommittedPending(err) != wantPending {
					t.Fatal("HTTP response origin lost its exact committed/fatal disposition")
				}
				if owner.ID != f.owner.ID || owner.Phase != ManagedStaging || !owner.SlotHeld || owner.ActiveInstance != "" || owner.PreparedSource != nil || owner.OperationRevision != 1 || intercepted.Load() != 1 {
					t.Fatal("response failure changed original ownership or failed to finish")
				}
				for _, sibling := range []error{errors.New("independent metadata failure"), &kaggle.CPUInputLocalError{}, &kaggle.CPUResponseCloseError{}} {
					if managedCPUExpectedCause(errors.Join(err, context.Canceled, sibling)) {
						t.Fatal("response origin concealed an independent fatal sibling")
					}
				}
				checkpoint := ciReadCheckpoint(t, f.f.c, owner.ID)
				if method == "StartBlobUpload" && (!checkpoint.Uploads[0].Started || checkpoint.Uploads[0].Token != "" || checkpoint.Uploads[0].Complete || checkpoint.DatasetCreateStarted) {
					t.Fatal("incomplete start response did not retain original unknown effect")
				}
				if method == "CreateDataset" && (!checkpoint.DatasetCreateStarted || checkpoint.CreateAcknowledged) {
					t.Fatal("incomplete create response invented an acknowledgment")
				}
				bundle, bundleErr := f.f.c.FiniteBundle(context.Background(), owner.BundleID)
				if bundleErr != nil || bundle.BundleDigest != f.env.BundleDigest {
					t.Fatal("response failure changed original assignment rights")
				}
				starts, puts, creates := f.starts.Load(), f.puts.Load(), f.creates.Load()
				inspections := f.inspections.Load()
				// A lost create reply may use only the existing original readiness
				// recovery. Keep that exact dataset not-ready; no effect is replayed.
				f.ready.Store(false)
				fail.Store(false)
				replayed, replayErr := f.advance(t, setup)
				if !managedCPUCommittedPending(replayErr) || replayed.Phase != ManagedStaging || replayed.PreparedSource != nil || f.starts.Load() != starts || f.puts.Load() != puts || f.creates.Load() != creates || f.saves.Load() != 0 || !reflect.DeepEqual(checkpoint, ciReadCheckpoint(t, f.f.c, owner.ID)) {
					t.Fatal("original recovery replayed an effect or changed its checkpoint")
				}
				if method == "StartBlobUpload" && f.inspections.Load() != inspections {
					t.Fatal("unknown start was probed during recovery")
				}
				t.Logf("http200_incomplete=%t committed_pending=%t command_http1_tls13=true original_effects_not_replayed=true", wantPending, wantPending)
			})
		}
	}
}
