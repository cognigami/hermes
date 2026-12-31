package agent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func reservationRunner(t *testing.T, size int64) (*host, *runner, contracts.Artifact, *atomic.Int64) {
	t.Helper()
	cfg := hostTestConfig(t.TempDir())
	cfg.HostID = "host"
	cfg.MaxArtifactBytes = 128 << 20
	h, err := openHost(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	if err = h.initializeLocalSpool(); err != nil {
		t.Fatal(err)
	}
	budget := admissionBudget()
	budget.Approval.Limits.SpoolBytes = 256 << 20
	budget.Profiles[0].Allocation.Resources.SpoolBytes = 64 << 20
	if err = h.installBudget(budget); err != nil {
		t.Fatal(err)
	}
	h.admission.observe = func(string) (contracts.HostObservation, error) {
		return contracts.HostObservation{Resources: budget.Approval.Limits, AvailableSpoolBytes: 256 << 20}, nil
	}
	digest := contracts.Hash([]byte("declared immutable bytes"))
	if size == 1<<20 || size == 30<<20 {
		digest = contracts.Hash(bytes.Repeat([]byte("x"), int(size)))
	}
	ref := contracts.Artifact{Digest: digest, Size: size, MediaType: "application/octet-stream"}
	w := workFor("input-reservation")
	w.Budget = &budget
	w.Assignment.Profile = budget.Profiles[0].ID
	w.Assignment.PolicyRevision = budget.PolicyRevision
	w.Assignment.Allocation = budget.Profiles[0].Allocation
	w.Package.Preparation = []contracts.Artifact{ref}
	w.Units[0].Inputs = []contracts.Artifact{ref} // Same digest is one physical cache/copy, not two.
	w.Assignment.PackageDigest, _ = contracts.Digest(*w.Package)
	r, err := h.receive(w)
	if err != nil {
		t.Fatal(err)
	}
	calls := new(atomic.Int64)
	r.cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, errors.New("input should not be fetched")
	})}}
	return h, r, ref, calls
}
func TestColdKnownInputSpoolShortfallBeforeNetworkOrMaterialization(t *testing.T) {
	h, r, ref, calls := reservationRunner(t, 100<<20)
	err := r.fetchInputs(context.Background())
	if !errors.Is(err, errResourceStopped) || calls.Load() != 0 {
		t.Fatal("known200MiB footprint performed IO before64MiB admission", err)
	}
	if r.j.ResourceStop == nil || r.j.ResourceStop.Source != "local_spool_accounting" || r.j.ResourceStop.Phase != "prepare" || r.j.ResourceStop.GrantIndex != 0 || r.j.ResourceStop.ConfirmedMinimum.SpoolBytes < 200<<20 || r.j.ResourceStop.KnownInadequateLimit != 64<<20 {
		t.Fatal("exact software footprint was not typed retry evidence")
	}
	for _, path := range []string{filepath.Join(h.cfg.Root, "blobs", ref.Digest), filepath.Join(r.cfg.Root, "work", "inputs", ref.Digest)} {
		if _, err = os.Stat(path); !os.IsNotExist(err) {
			t.Fatal("denied input wrote bytes", err)
		}
	}
	var charged int
	if err = h.spool.db.QueryRow("SELECT count(*) FROM spool_files WHERE key=?", "blob/"+ref.Digest).Scan(&charged); err != nil || charged != 0 {
		t.Fatal("failed preflight committed impossible reservation", err)
	}
	var final contracts.FinalReport
	r.cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Path {
		case "/v1/receipt", "/v1/resource-stop":
			return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Received: true})
		case "/v1/reconcile":
			return shutdownResponse(contracts.ReconcileResult{SchemaVersion: 1, State: "quiescent_pending_delivery"})
		case "/v1/control/poll":
			<-req.Context().Done()
			return nil, req.Context().Err()
		case "/v1/final":
			if err := contracts.Decode(req.Body, &final); err != nil {
				return nil, err
			}
			return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Quiescent: true})
		default:
			return nil, fmt.Errorf("unexpected no-start operation %s", req.URL.Path)
		}
	})}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err = r.assignment(ctx); err != nil {
		t.Fatal(err)
	}
	if !r.j.FinalSent || !r.j.Quiescent || r.j.ProcessStarted || r.j.LaunchFailed || !r.j.ResourceStopAcknowledged || len(final.NeverStarted) != 1 || len(final.Interrupted) != 0 || final.LaunchFailed {
		t.Fatal("software quota failure did not retain accurate acknowledged no-start resource disposition")
	}
}
func TestVerifiedInputCacheAndPrivateCopyReuseRemainChargedOnce(t *testing.T) {
	h, r, _, calls := reservationRunner(t, 1<<20)
	body := bytes.Repeat([]byte("x"), 1<<20)
	ref := contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/octet-stream"}
	if err := r.publishBlob(context.Background(), ref.Digest, ref.Size, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	if err := r.fetchInputs(context.Background()); err != nil || calls.Load() != 0 {
		t.Fatal("verified cache was fetched again", err)
	}
	dir := filepath.Join(r.cfg.Root, "work")
	if err := r.stage(context.Background(), dir); err != nil {
		t.Fatal(err)
	}
	first, err := h.spool.Snapshot([]string{r.j.Work.Assignment.AssignmentID})
	if err != nil {
		t.Fatal(err)
	}
	if first.OwnedBytes[r.j.Work.Assignment.AssignmentID] < 2*ref.Size {
		t.Fatal("same digest hid a second physical private copy")
	}
	if err = r.stage(context.Background(), dir); err != nil {
		t.Fatal(err)
	}
	second, err := h.spool.Snapshot([]string{r.j.Work.Assignment.AssignmentID})
	if err != nil || second.TotalBytes != first.TotalBytes || second.Revision != first.Revision {
		t.Fatal("verified reuse rewrote/recharged a physical destination", err)
	}
	file, err := os.Open(filepath.Join(dir, "inputs", ref.Digest))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	copied, err := io.ReadAll(file)
	if err != nil || !bytes.Equal(copied, body) {
		t.Fatal("private immutable bytes changed", err)
	}
}

type acquisitionFailureReader struct{ err error }

func (r acquisitionFailureReader) Read([]byte) (int, error) { return 0, r.err }

type acquisitionCloseFailure struct {
	io.ReadCloser
	err error
}

func (r acquisitionCloseFailure) Close() error { return errors.Join(r.ReadCloser.Close(), r.err) }

func TestInputAcquisitionRetriesReadOnlyFailuresButKeepsIndependentCloseFatal(t *testing.T) {
	for _, mode := range []string{"transport", "body-read", "close"} {
		t.Run(mode, func(t *testing.T) {
			_, r, ref, _ := reservationRunner(t, 1<<20)
			body := bytes.Repeat([]byte("x"), 1<<20)
			calls := 0
			fatal := errors.New("independent input response close failure")
			r.cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
				calls++
				if calls == 1 && mode == "transport" {
					return nil, io.ErrUnexpectedEOF
				}
				reader := io.Reader(bytes.NewReader(body))
				if calls == 1 && mode == "body-read" {
					reader = io.MultiReader(bytes.NewReader(body[:100]), acquisitionFailureReader{io.ErrUnexpectedEOF})
				}
				response := &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(reader)}
				if mode == "close" {
					response.Body = acquisitionCloseFailure{response.Body, fatal}
				}
				return response, nil
			})}}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			err := r.fetchInputs(ctx)
			if mode == "close" {
				if !errors.Is(err, fatal) || calls != 1 || completedAssignment(err) {
					t.Fatal("independent close fatal was hidden/retried", err)
				}
				return
			}
			verified, lookupErr := r.spool.Verified(ref.Digest, ref.Size)
			if err != nil || lookupErr != nil || !verified || calls != 2 {
				t.Fatal("bounded immutable GET did not recover its transient failure", calls, err, lookupErr)
			}
		})
	}
}
func TestPrelaunchDeniedInputFinalizesNoChildWithoutRefundOrHostFailure(t *testing.T) {
	_, r, _, _ := reservationRunner(t, 1<<20)
	var final contracts.FinalReport
	r.cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Path {
		case "/v1/receipt":
			return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Received: true})
		case "/v1/control/poll":
			<-req.Context().Done()
			return nil, req.Context().Err()
		case "/v1/reconcile":
			return shutdownResponse(contracts.ReconcileResult{SchemaVersion: 1, State: "quiescent_pending_delivery"})
		case "/v1/final":
			if err := contracts.Decode(req.Body, &final); err != nil {
				return nil, err
			}
			return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Quiescent: true})
		default:
			return &http.Response{StatusCode: 403, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(nil))}, nil
		}
	})}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := r.assignment(ctx)
	var denied *controllerclient.HTTPError
	if !completedAssignment(err) || !errors.As(err, &denied) || denied.Status != 403 || !r.j.FinalSent || !r.j.Quiescent || r.j.ProcessStarted || !final.LaunchFailed || len(final.NeverStarted) != 1 || r.j.ResourceStop != nil {
		t.Fatal("no-child acquisition denial lost final/cause or invented resource/refund authority", err)
	}
}

func TestProspectiveInputReservationUsesSharedHostCapacityAndRollsBack(t *testing.T) {
	h, r, _, _ := reservationRunner(t, 1<<20)
	id := r.j.Work.Assignment.AssignmentID
	second := r.j.Work
	second.Assignment = &contracts.Assignment{}
	*second.Assignment = *r.j.Work.Assignment
	second.Assignment.AssignmentID = "second-shared-host-reservation"
	if _, err := h.receive(second); err != nil {
		t.Fatal(err)
	}
	h.admission.observe = func(string) (contracts.HostObservation, error) {
		return contracts.HostObservation{Resources: contracts.ResourceVector{CPUMilli: 4000, MemoryBytes: 512 << 20, SpoolBytes: 120 << 20}, AvailableSpoolBytes: 256 << 20}, nil
	}
	before, err := h.spool.Snapshot([]string{id})
	if err != nil {
		t.Fatal(err)
	}
	err = h.admission.reserve(context.Background(), id, []spoolCharge{{key: "blob/" + contracts.Hash([]byte("shared pending")), size: 1 << 20}})
	if err != errSpoolAdmissionWait {
		t.Fatal("two original64MiB allocations plus baseline bypassed shared120MiB host limit", err)
	}
	after, err := h.spool.Snapshot([]string{id})
	if err != nil || after.TotalBytes != before.TotalBytes || after.Revision != before.Revision {
		t.Fatal("waitable aggregate shortage committed payload reservation", err)
	}
}
