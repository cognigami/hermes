package agent

import (
	"bytes"
	"context"
	"errors"
	"hermes/internal/contracts"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestReservedDistinctInputsKeepUnmaterializedPrivateBytesInFreeSpaceDemand(t *testing.T) {
	h, a, refA, _ := reservationRunner(t, 30<<20)
	budget := *a.j.Work.Budget
	dataB := bytes.Repeat([]byte("y"), 30<<20)
	refB := contracts.Artifact{Digest: contracts.Hash(dataB), Size: int64(len(dataB)), MediaType: "application/octet-stream"}
	work := isolationWork("distinct-input-peer", budget, false)
	work.Package.Preparation = []contracts.Artifact{refB}
	work.Units[0].Inputs = []contracts.Artifact{refB}
	work.Assignment.PackageDigest, _ = contracts.Digest(*work.Package)
	b, err := h.receive(work)
	if err != nil {
		t.Fatal(err)
	}
	var available atomic.Int64
	available.Store(256 << 20)
	h.admission.observe = func(string) (contracts.HostObservation, error) {
		return contracts.HostObservation{Resources: budget.Approval.Limits, AvailableSpoolBytes: available.Load()}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, r := range []*runner{a, b} {
		if err = r.reserveInputs(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err = a.publishBlob(ctx, refA.Digest, refA.Size, bytes.NewReader(bytes.Repeat([]byte("x"), 30<<20))); err != nil {
		t.Fatal(err)
	}
	if err = b.publishBlob(ctx, refB.Digest, refB.Size, bytes.NewReader(dataB)); err != nil {
		t.Fatal(err)
	}
	if err = a.stage(ctx, filepath.Join(a.cfg.Root, "work")); err != nil {
		t.Fatal(err)
	}
	owners := []string{a.j.Work.Assignment.AssignmentID, b.j.Work.Assignment.AssignmentID}
	before, err := h.spool.Snapshot(owners)
	if err != nil {
		t.Fatal(err)
	}
	relative, err := h.spool.relative(filepath.Join(b.cfg.Root, "work", "inputs", refB.Digest))
	if err != nil {
		t.Fatal(err)
	}
	key := spoolKey(relative)
	charges := []spoolCharge{{key: key, size: refB.Size}}
	available.Store(10 << 20)
	// Indexed-only old math admits this exact state: zero new ledger delta and
	// about8MiB remaining entitlement. The actual pending private copy is30MiB.
	capacity, err := h.admission.capacity()
	if err != nil {
		t.Fatal(err)
	}
	if fits, err := h.admission.fitsLocked(b.j.Work.Assignment.AssignmentID, capacity, before); err != nil || !fits {
		t.Fatal("fixture does not expose the previous zero-delta admission hole", err)
	}
	if err = h.admission.reserve(ctx, b.j.Work.Assignment.AssignmentID, charges); err != errSpoolAdmissionWait {
		t.Fatal("existing pending private reservation was treated as materialized", err)
	}
	blocked, stop := context.WithTimeout(ctx, 120*time.Millisecond)
	err = b.stage(blocked, filepath.Join(b.cfg.Root, "work"))
	stop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("low observed free bytes allowed private materialization", err)
	}
	if _, err = os.Lstat(filepath.Join(b.cfg.Root, "work", "inputs", refB.Digest)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("private bytes were written before free-space admission", err)
	}
	after, err := h.spool.Snapshot(owners)
	if err != nil || after.TotalBytes != before.TotalBytes || after.Revision != before.Revision || b.j.ResourceStop != nil {
		t.Fatal("aggregate shortage changed ledger or fabricated an inadequate profile", err)
	}
	// Partial known copies count only the remaining physical growth. This is not
	// an additional allocation; TOTAL charges remain unchanged throughout.
	target := filepath.Join(b.cfg.Root, "work", "inputs", refB.Digest)
	if err = os.MkdirAll(filepath.Dir(target), 0700); err != nil {
		t.Fatal(err)
	}
	partial, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = partial.Write(dataB[:10<<20]); err != nil {
		partial.Close()
		t.Fatal(err)
	}
	if err = partial.Sync(); err != nil {
		partial.Close()
		t.Fatal(err)
	}
	if err = partial.Close(); err != nil {
		t.Fatal(err)
	}
	available.Store(29 << 20)
	if err = h.admission.reserve(ctx, b.j.Work.Assignment.AssignmentID, charges); err != nil {
		t.Fatal("remaining20MiB was conservatively charged as another full30MiB copy", err)
	}
	available.Store(128 << 20)
	if err = b.stage(ctx, filepath.Join(b.cfg.Root, "work")); err != nil {
		t.Fatal("ample free-space control did not materialize exact reserved input", err)
	}
	verified, err := h.spool.verifiedCopy(target, refB.Size)
	if err != nil || !verified {
		t.Fatal("successful private copy lost verification", err)
	}
	available.Store(20 << 20)
	if err = h.admission.reserve(ctx, b.j.Work.Assignment.AssignmentID, charges); err != nil {
		t.Fatal("already physical verified inputs were charged as future free-space demand", err)
	}
}
