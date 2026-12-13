package agent

import (
	"bytes"
	"context"
	"errors"
	"hermes/internal/artifacts"
	"hermes/internal/contracts"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A later host approval raises the spool ceiling together with controller
// overhead. Both original allocations still fit either coherent budget. Mixing
// the old ceiling with the new overhead must not strand only the older result.
func TestNativePublicationAcrossRaisedHostBudget(t *testing.T) {
	root, store, index := spoolFixture(t)
	old := admissionBudget()
	old.PolicyRevision = 7
	old.Approval.Limits = contracts.ResourceVector{CPUMilli: 4000, MemoryBytes: 13958643712, SpoolBytes: 257698037760}
	old.Approval.Baseline = contracts.ResourceVector{CPUMilli: 875, MemoryBytes: 268435456, SpoolBytes: 1073741824}
	old.ControllerOverhead = contracts.ResourceVector{CPUMilli: 250, MemoryBytes: 1342177280, SpoolBytes: 212736744406}
	old.Profiles[0].Allocation.Resources = contracts.ResourceVector{CPUMilli: 1000, MemoryBytes: 4294967296, SpoolBytes: 2147483648}
	current := old
	current.PolicyRevision = 9
	current.Approval.Limits.SpoolBytes = 300647710720
	current.ControllerOverhead.MemoryBytes = 1610612736
	current.ControllerOverhead.SpoolBytes = 267479256482
	manager, err := newAdmission(root, index, old)
	if err != nil {
		t.Fatal(err)
	}
	manager.observe = func(string) (contracts.HostObservation, error) {
		return contracts.HostObservation{Resources: contracts.ResourceVector{CPUMilli: 4000, MemoryBytes: 16 << 30, SpoolBytes: 1 << 40}, AvailableSpoolBytes: 128 << 30}, nil
	}
	if err := index.record(context.Background(), "blob/"+contracts.Hash([]byte("retained synthetic accounting")), 2759016493, "retired", false); err != nil {
		t.Fatal(err)
	}
	older := receiptForAdmission("older-native-publication", old)
	newer := receiptForAdmission("newer-native-publication", current)
	for _, j := range []journal{older, newer} {
		if err := manager.register(j); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := manager.try(older.Work.Assignment.AssignmentID); err != nil || !ok {
		t.Fatal("original coherent host budget did not fit", ok, err)
	}
	if err := manager.update(current); err != nil {
		t.Fatal(err)
	}
	// First establish the reported asymmetry: the new sibling can publish.
	for _, j := range []journal{newer, older} {
		id := j.Work.Assignment.AssignmentID
		t.Run(id, func(t *testing.T) {
			dir := filepath.Join(root, "active", contracts.Hash([]byte(id)))
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
			j.Started = []string{j.Work.Assignment.Units[0].UnitID}
			j.ProcessStarted = true
			r := &runner{cfg: Config{Root: dir}, j: j, store: store, spool: index, admission: manager}
			body := bytes.Repeat([]byte(id[:1]), 1043185)
			digest := contracts.Hash(body)
			// Only this synthetic check is bounded; no production execution expiry.
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			if err := r.publishBlob(ctx, digest, int64(len(body)), bytes.NewReader(body)); err != nil {
				t.Fatal("closed original result did not publish under raised host budget", err)
			}
			if err := store.Contains(digest, int64(len(body))); err != nil {
				t.Fatal(err)
			}
			candidate := contracts.Candidate{SchemaVersion: 1, AssignmentID: id, AttemptID: id, UnitID: j.Started[0], SpecDigest: j.Work.Assignment.Units[0].SpecDigest, Outcome: "success", Files: []contracts.ResultFile{{Path: "result.json", Artifact: contracts.Artifact{Digest: digest, Size: int64(len(body)), MediaType: "application/json"}}}}
			if err := candidate.Validate(); err != nil {
				t.Fatal(err)
			}
			if err := r.persistCandidate(candidate); err != nil {
				t.Fatal(err)
			}
			if r.j.Work.Assignment.Allocation != old.Profiles[0].Allocation || len(r.j.Candidates) != 1 {
				t.Fatal("publication changed the issued allocation or lost the candidate")
			}
		})
	}
	// An updated host approval is not a larger original assignment entitlement.
	// It also cannot bypass a lower CURRENT host ceiling or actual disk pressure.
	for _, dimension := range []string{"issued-spool", "current-spool", "physical-total", "physical-free", "owner-quota", "overflow"} {
		t.Run(dimension, func(t *testing.T) {
			id := older.Work.Assignment.AssignmentID
			entry := manager.entries[id]
			original := entry
			budget := manager.budget
			observe := manager.observe
			failure := manager.failure
			defer func() {
				manager.entries[id] = original
				manager.budget = budget
				manager.observe = observe
				manager.failure = failure
			}()
			switch dimension {
			case "issued-spool":
				entry.issued.Approval.Limits.SpoolBytes = entry.issued.ControllerOverhead.SpoolBytes
				manager.entries[id] = entry
			case "current-spool":
				lower := current
				lower.PolicyRevision++
				lower.Approval.Limits.SpoolBytes = old.Approval.Limits.SpoolBytes
				if err := manager.update(lower); err != nil {
					t.Fatal(err)
				}
			case "physical-total", "physical-free":
				manager.observe = func(path string) (contracts.HostObservation, error) {
					observation, err := observe(path)
					if dimension == "physical-total" {
						observation.Resources.SpoolBytes = old.Approval.Limits.SpoolBytes
					} else {
						observation.AvailableSpoolBytes = 0
					}
					return observation, err
				}
			case "overflow":
				manager.budget.ControllerOverhead.SpoolBytes = int64(^uint64(0) >> 1)
			}
			before, err := index.Snapshot([]string{id})
			if err != nil {
				t.Fatal(err)
			}
			size := int64(1)
			if dimension == "owner-quota" {
				size = entry.allocation.Resources.SpoolBytes + 1
			}
			err = manager.reserve(context.Background(), id, []spoolCharge{{key: "blob/" + contracts.Hash([]byte(dimension)), size: size}})
			if dimension == "owner-quota" {
				var short *inputSpoolShortfall
				if !errors.As(err, &short) {
					t.Fatal("issued owner quota was bypassed", err)
				}
			} else if dimension == "overflow" {
				if err == nil || err == errSpoolAdmissionWait {
					t.Fatal("overflow was not a hard failure", err)
				}
			} else if err != errSpoolAdmissionWait {
				t.Fatal("storage restriction was bypassed", err)
			}
			after, snapshotErr := index.Snapshot([]string{id})
			if snapshotErr != nil || after.TotalBytes != before.TotalBytes || after.Revision != before.Revision {
				t.Fatal("denied publication changed retained-byte accounting", snapshotErr)
			}
		})
	}
}

type mustNotRead struct{ t *testing.T }

func (r mustNotRead) Read([]byte) (int, error) {
	r.t.Error("publication read after authority cleanup failure")
	return 0, errors.New("read forbidden")
}
func TestFailedArtifactCleanupClosesAllHostPublicationAndGrantGates(t *testing.T) {
	manager := &admission{entries: map[string]reservation{}}
	first := runner{j: journal{Work: testWork()}, admission: manager}
	other := runner{j: journal{Work: testWork()}, admission: manager}
	failure := errors.Join(artifacts.ErrIngressCleanup, errors.New("retained staging inode"))
	first.blockFailedArtifactCleanup(failure)
	if !first.j.GateClosed || !errors.Is(manager.err(), artifacts.ErrIngressCleanup) {
		t.Fatal("cleanup failure did not latch host")
	}
	if e := other.publishBlob(context.Background(), "", 0, mustNotRead{t}); !errors.Is(e, artifacts.ErrIngressCleanup) {
		t.Fatal("publication continued after failure", e)
	}
	other.mu.Lock()
	open, e := other.gateOpenLocked()
	other.mu.Unlock()
	if open || !errors.Is(e, artifacts.ErrIngressCleanup) || !other.j.GateClosed {
		t.Fatal("neighbour could grant another unit", open, e)
	}
}
