package agent

import (
	"encoding/json"
	"hermes/internal/contracts"
	"os"
	"path/filepath"
	"testing"
)

func TestNativeInspectionAll64UncertainOwnersAndNoPayloadAccess(t *testing.T) {
	f := newNativeRecoveryFixture(t, 1)
	b, err := os.ReadFile(filepath.Join(f.root, "active.json"))
	if err != nil {
		t.Fatal(err)
	}
	var inventory hostInventory
	if err = json.Unmarshal(b, &inventory); err != nil {
		t.Fatal(err)
	}
	original := f.runners[0].j
	for i := 1; i < maxActiveJournals; i++ {
		j := original
		a := *j.Work.Assignment
		a.AssignmentID = ID()
		j.Work.Assignment = &a
		j.Started = nil
		j.Candidates = nil
		j.Delivered = 0
		digest, _ := contracts.Digest(a)
		inventory.Entries = append(inventory.Entries, activeEntry{a.AssignmentID, digest})
		dir := filepath.Join(f.root, "active", contracts.Hash([]byte(a.AssignmentID)))
		if err = os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err = durable(filepath.Join(dir, "journal.json"), j); err != nil {
			t.Fatal(err)
		}
	}
	if err = durable(filepath.Join(f.root, "active.json"), inventory); err != nil {
		t.Fatal(err)
	}
	// Payload paths are deliberately unusable. Metadata inspection must not open
	// the artifact store or infer termination from zero retained candidates.
	if err = os.Rename(filepath.Join(f.root, "blobs"), filepath.Join(f.root, "original-blobs")); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(filepath.Join(f.root, "nonexistent-payload-store"), filepath.Join(f.root, "blobs")); err != nil {
		t.Fatal(err)
	}
	q := CheckLocalQuiescence(f.root)
	if q.State != "uncertain" || len(q.Assignments) != 64 || q.PendingDelivery != 65 {
		t.Fatal(q)
	}
	for _, summary := range q.Assignments {
		if summary.State != "uncertain" || len(summary.AssignmentDigest) != 64 || len(summary.JournalDigest) != 64 || !summary.ProcessStarted || summary.Quiescent || !summary.Uncertain {
			t.Fatal(summary)
		}
	}
	inventory.Entries = append(inventory.Entries, activeEntry{"excess", contracts.Hash(nil)})
	if err = durable(filepath.Join(f.root, "active.json"), inventory); err != nil {
		t.Fatal(err)
	}
	if q = CheckLocalQuiescence(f.root); q.State != "uncertain" || len(q.Assignments) != 0 {
		t.Fatal("excessive inventory partially trusted", q)
	}
}
