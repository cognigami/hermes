package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

func TestNativeClosedRecoveryKeepsCurrentHostIdentityAndOriginalQuota(t *testing.T) {
	for _, mode := range []string{"foreign-worker", "foreign-host", "older-policy", "owner-quota", "retained-bytes", "sibling-allocation", "wrong-bytes"} {
		t.Run(mode, func(t *testing.T) {
			f := newClosedRecoveryFixture(t)
			p := closedRecoveryPeer{t: t, f: &f}
			switch mode {
			case "foreign-worker":
				f.budget.Approval.WorkerID = "foreign-worker"
			case "foreign-host":
				f.budget.Approval.HostID = "foreign-host"
			case "older-policy":
				f.budget.PolicyRevision = 0
			case "owner-quota":
				r := f.runners[0]
				r.j.Work.Assignment.Allocation.Resources.SpoolBytes = 1
				r.j.Work.Budget.Profiles[0].Allocation.Resources.SpoolBytes = 1
				// Seal a synthetic originally inadequate allocation, not an
				// operator mutation of an issued real assignment.
				if err := durable(filepath.Join(r.cfg.Root, "journal.json"), r.j); err != nil {
					t.Fatal(err)
				}
				var active hostInventory
				file, err := os.ReadFile(filepath.Join(f.root, "active.json"))
				if err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(file, &active); err != nil {
					t.Fatal(err)
				}
				active.Entries[0].Digest, _ = contracts.Digest(*r.j.Work.Assignment)
				if err := durable(filepath.Join(f.root, "active.json"), active); err != nil {
					t.Fatal(err)
				}
				f.refreshRequests(t)
				f.requests[0].ClosedManifestPath = "closed.json"
				f.requests[0].ClosedCandidateDigest, _ = contracts.Digest(f.candidate)
			case "retained-bytes", "sibling-allocation":
				h, err := openHost(hostTestConfig(f.root))
				if err != nil {
					t.Fatal(err)
				}
				if mode == "sibling-allocation" {
					w := workFor("uncertain-sibling")
					budget := f.budget
					budget.Profiles = append([]contracts.ResourceProfile(nil), budget.Profiles...)
					budget.Profiles[0].Allocation.Resources.SpoolBytes = 64 << 20
					w.Budget = &budget
					w.Assignment.Profile = budget.Profiles[0].ID
					w.Assignment.Allocation = budget.Profiles[0].Allocation
					sibling, err := h.receive(w)
					if err != nil {
						t.Fatal(err)
					}
					sibling.j.ProcessStarted, sibling.j.Uncertain = true, true
					if err := sibling.save(); err != nil {
						t.Fatal(err)
					}
				}
				if err := h.initializeLocalSpool(); err != nil {
					t.Fatal(err)
				}
				if mode == "retained-bytes" {
					if err := h.spool.record(context.Background(), "blob/"+contracts.Hash([]byte("retired accounted bytes")), 64<<20, "retired", false); err != nil {
						t.Fatal(err)
					}
				}
				if err := h.Close(); err != nil {
					t.Fatal(err)
				}
			case "wrong-bytes":
				path := filepath.Join(filepath.Dir(f.manifest), "result.json")
				if err := os.WriteFile(path, bytes.Repeat([]byte("x"), int(f.candidate.Files[0].Artifact.Size)), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := RecoverTerminated(context.Background(), p.config(), f.requests[0]); err == nil || p.puts != 0 || p.finals != 0 {
				t.Fatal("storage/identity/byte bound bypassed", mode, err)
			}
			j := recoveryJournal(t, f.root, f.requests[0].AssignmentID, false)
			if len(j.Candidates) != 16 || j.FinalSent {
				t.Fatal("refusal lost retained result prefix or finalized")
			}
		})
	}
}

func TestNativeClosedStorageOnlyKeepsPendingFutureAndPhysicalBounds(t *testing.T) {
	root, _, index := spoolFixture(t)
	budget := admissionBudget()
	manager, err := newAdmission(root, index, budget)
	if err != nil {
		t.Fatal(err)
	}
	j := receiptForAdmission("original-storage", budget)
	if err := manager.register(j); err != nil {
		t.Fatal(err)
	}
	// No CPU/RAM or hard-tree execution authority is needed for a dead leaf;
	// all spool demand is still subject to the original/current/physical bounds.
	capacity := admissionCapacity{Resources: contracts.ResourceVector{SpoolBytes: 64 << 20}, AvailableSpoolBytes: 64 << 20}
	base := spoolSnapshot{OwnedBytes: map[string]int64{j.Work.Assignment.AssignmentID: 0}}
	if fits, err := manager.fitsCapacityLocked(j.Work.Assignment.AssignmentID, capacity, base, true); err != nil || !fits {
		t.Fatal("storage recovery readmitted execution", fits, err)
	}
	for _, mode := range []string{"physical-total", "pending", "future"} {
		current := capacity
		snapshot := base
		if mode == "physical-total" {
			current.Resources.SpoolBytes = 1
		}
		if mode == "pending" {
			snapshot.PendingBytes = capacity.AvailableSpoolBytes + 1
		}
		if mode == "future" {
			current.AvailableSpoolBytes = j.Work.Assignment.Allocation.Resources.SpoolBytes - 1
		}
		if fits, err := manager.fitsCapacityLocked(j.Work.Assignment.AssignmentID, current, snapshot, true); err != nil || fits {
			t.Fatal("storage-only bypassed physical bound", mode, fits, err)
		}
	}
}

func TestNativeCanceledAssignmentCannotSendInterruptedFinal(t *testing.T) {
	f := newClosedRecoveryFixture(t)
	r := f.runners[0]
	r.spool = nil // A closed fixture handle is not live authority.
	r.j.Quiescent, r.j.Uncertain = true, false
	r.terminalPersisted = true
	calls := 0
	r.cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
		if req.Context().Err() == nil {
			t.Error("shutdown replaced original canceled context")
		}
		if req.URL.Path == "/v1/final" {
			calls++
		}
		return nil, req.Context().Err()
	})}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.assignment(ctx); !errors.Is(err, context.Canceled) || calls != 0 || r.j.FinalSent || len(r.j.Candidates) != 16 || len(r.j.Started) != 17 {
		t.Fatal("canceled shutdown finalized the unrecorded closed unit", err, calls)
	}
}
