package agent

import (
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNativeConnectedOmissionRequiresPositiveAttestationAcrossReceivePrefixes(t *testing.T) {
	for _, phase := range []string{"incoming", "intent", "journal", "active"} {
		t.Run(phase, func(t *testing.T) {
			p := newNativeConnectedClockPeer()
			p.attest = false
			cfg := nativeConnectedClockConfig(t, t.TempDir(), "clean", "")
			cfg.Client = p.client()
			if phase != "incoming" {
				h, err := openHost(cfg)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = h.pollRequest(); err != nil {
					t.Fatal(err)
				}
				crash := errors.New("synthetic receive crash")
				h.testReceiveBoundary = func(at string) error {
					if at == phase {
						return crash
					}
					return nil
				}
				if _, err = h.receive(p.work); err != crash {
					t.Fatal(err)
				}
				if err = h.Close(); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := Run(ctx, cfg); err == nil || !strings.Contains(err.Error(), "attest") {
				t.Fatal("missing native attestation did not close starts", err)
			}
			if len(p.reports) != 1 || p.calls["/v1/receipt"] != 0 || p.calls["/v1/final"] != 0 || p.calls["/v1/control/poll"] != 0 {
				t.Fatal("missing attestation admitted execution/delivery", p.calls)
			}
			h, err := openHost(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer h.Close()
			r := h.active[p.work.Assignment.AssignmentID]
			if r == nil || r.j.NativeClockAssignmentDigest != "" || r.j.ProcessStarted || r.j.Quiescent || r.j.Uncertain || r.j.FinalSent || len(r.j.Started) != 0 {
				t.Fatal("rejection fabricated execution or FINAL", r)
			}
			if _, err = os.Stat(filepath.Join(r.cfg.Root, "work", "manifest.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("missing attestation opened preparation", err)
			}
		})
	}
}

func TestNativeConnectedOmissionRechecksExactRegisteredAuthority(t *testing.T) {
	for _, mode := range []string{"client-only", "missing-http", "worker", "session", "runtime", "host", "digest", "bounded", "finite", "finite-runtime", "finite-output", "kaggle-admission", "missing-spool", "wrong-spool", "missing-admission", "missing-entry", "entry-allocation", "entry-issued", "current-host", "issued-host", "profile", "root"} {
		t.Run(mode, func(t *testing.T) {
			_, r, _ := nativeConnectedClockFixture(t, "clean")
			switch mode {
			case "client-only":
				r.j.NativeClockAssignmentDigest = ""
			case "missing-http":
				r.cfg.Client.HTTP = nil
			case "worker":
				r.cfg.WorkerID = "other"
			case "session":
				r.cfg.SessionID = "other"
			case "runtime":
				r.cfg.Runtime = "other"
			case "host":
				r.cfg.HostID = "other"
			case "digest":
				r.j.NativeClockAssignmentDigest = contracts.Hash([]byte("stale"))
			case "bounded":
				r.j.Work.Assignment.TerminateAt = time.Now().Add(time.Hour)
			case "finite":
				r.j.Finite = &finiteJournal{}
			case "finite-runtime":
				r.finiteRuntime = &FiniteRuntimeBinding{}
			case "finite-output":
				r.finiteOutput = &finiteOutput{}
			case "kaggle-admission":
				r.admission.kaggleCPU = &contracts.KaggleCPUProfile{}
			case "missing-spool":
				r.spool = nil
			case "wrong-spool":
				r.admission.spool = &spool{}
			case "missing-admission":
				r.admission = nil
			case "missing-entry":
				delete(r.admission.entries, r.j.Work.Assignment.AssignmentID)
			case "entry-allocation":
				entry := r.admission.entries[r.j.Work.Assignment.AssignmentID]
				entry.allocation.Resources.CPUMilli++
				r.admission.entries[r.j.Work.Assignment.AssignmentID] = entry
			case "entry-issued":
				entry := r.admission.entries[r.j.Work.Assignment.AssignmentID]
				entry.issued.PolicyRevision++
				r.admission.entries[r.j.Work.Assignment.AssignmentID] = entry
			case "current-host":
				r.admission.budget.Approval.HostID = "other"
			case "issued-host":
				budget := *r.j.Work.Budget
				budget.Approval.HostID = "other"
				r.j.Work.Budget = &budget
			case "profile":
				r.j.Work.Assignment.Profile = "other"
			case "root":
				r.cfg.Root = filepath.Join(r.cfg.Root, "different")
			}
			if mode == "bounded" {
				// A partial triplet is malformed, not a legitimate bounded assignment.
				if err := validateConnectedWork(r.j.Work); err == nil {
					t.Fatal("partial clock triplet accepted")
				}
				return
			}
			if ctx, cancel, err := r.executionContext(context.Background()); err == nil {
				cancel()
				t.Fatal("unqualified native omission received context", ctx)
			}
			if allowed, err := r.grant("first"); err == nil || allowed || len(r.j.Started) != 0 {
				t.Fatal("unqualified native grant escaped authority", allowed, err)
			}
		})
	}
}

func TestNativeClockAttestationPersistenceIsBoundToOriginalAssignment(t *testing.T) {
	_, r, _ := nativeConnectedClockFixture(t, "clean")
	original, err := json.Marshal(r.j)
	if err != nil {
		t.Fatal(err)
	}
	var reopened journal
	if err = json.Unmarshal(original, &reopened); err != nil || reopened.NativeClockAssignmentDigest != r.j.NativeClockAssignmentDigest {
		t.Fatal(reopened, err)
	}
	for _, mode := range []string{"stale", "bounded", "finite", "budget"} {
		t.Run(mode, func(t *testing.T) {
			var j journal
			if err := json.Unmarshal(original, &j); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "stale":
				j.Work.Assignment.AssignmentID = "different"
			case "bounded":
				now := time.Now().UTC()
				j.Work.Assignment.StopNewUnitsAt = now.Add(time.Hour)
				j.Work.Assignment.TerminateAt = now.Add(2 * time.Hour)
				j.Work.Assignment.HandoffDeadline = now.Add(3 * time.Hour)
			case "finite":
				j.Finite = &finiteJournal{BundleID: "bundle", BundleDigest: contracts.Hash(nil), ExportRevision: 1}
				j.ReconcileRevision = 1
			case "budget":
				j.Work.Budget = nil
			}
			b, err := json.Marshal(j)
			if err != nil {
				t.Fatal(err)
			}
			var decoded journal
			if err = json.Unmarshal(b, &decoded); err == nil {
				t.Fatal("stale or foreign persisted native attestation accepted")
			}
		})
	}
}
