package agent

import (
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNativeConnectedOmissionRestartRetainsOriginalIdentityAndGrants(t *testing.T) {
	for _, cached := range []bool{false, true} {
		name := "legacy-pending-without-cache"
		if cached {
			name = "attested-pending"
		}
		t.Run(name, func(t *testing.T) {
			h, r, p := nativeConnectedClockFixture(t, "clean")
			originalReceipt := r.j.ReceiptWall
			if !cached {
				r.j.NativeClockAssignmentDigest = ""
				if err := r.save(); err != nil {
					t.Fatal(err)
				}
			}
			cfg := r.cfg
			cfg.Root = h.cfg.Root
			gate := filepath.Join(cfg.Root, "restart-preparation-release")
			cfg.RuntimeArgv = append(cfg.RuntimeArgv, "--native-clock-gate="+gate)
			p.polled = true
			if err := h.Close(); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- Run(ctx, cfg) }()
			waitForOwnedFixtureFile(t, gate+".entered")
			if err := os.WriteFile(gate, []byte("release"), 0600); err != nil {
				t.Fatal(err)
			}
			target := filepath.Join(cfg.Root, "completed", contracts.Hash([]byte(p.work.Assignment.AssignmentID)), "journal.json")
			waitForOwnedFixtureFile(t, target)
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			j := recoveryJournal(t, cfg.Root, p.work.Assignment.AssignmentID, true)
			expected, _ := contracts.Digest(*p.work.Assignment)
			if j.NativeClockAssignmentDigest != expected || j.Work.Assignment.SessionID != "session" || !j.Work.Assignment.ExecutionClocksOmitted() || !j.ReceiptWall.Equal(originalReceipt) || len(j.Started) != 3 || len(j.Candidates) != 3 || j.Delivered != 3 || !j.FinalSent {
				t.Fatal("restart reset original clock/identity/counter history", j)
			}
		})
	}
}

func TestNativeConnectedOmissionRestartDoesNotAdoptLostExecution(t *testing.T) {
	h, r, p := nativeConnectedClockFixture(t, "clean")
	r.j.ProcessStarted = true
	r.j.Started = []string{r.j.Work.Assignment.Units[0].UnitID}
	r.j.GateClosed = true
	if err := r.save(); err != nil {
		t.Fatal(err)
	}
	cfg := r.cfg
	cfg.Root = h.cfg.Root
	p.polled = true
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if err := Run(context.Background(), cfg); err == nil || !strings.Contains(err.Error(), "ownership uncertain") {
		t.Fatal("restart adopted an unowned process", err)
	}
	j := recoveryJournal(t, cfg.Root, p.work.Assignment.AssignmentID, false)
	if !j.Uncertain || j.Quiescent || j.FinalSent || len(j.Started) != 1 || len(j.Candidates) != 0 || !j.Work.Assignment.ExecutionClocksOmitted() || j.Work.Assignment.SessionID != "session" {
		t.Fatal("restart fabricated original ownership/progress", j)
	}
	if p.calls["/v1/register"] != 0 || p.calls["/v1/final"] != 0 {
		t.Fatal("uncertain restart reopened admission", p.calls)
	}
}

func TestNativeBoundedReconciliationCannotAcquireOmissionPermission(t *testing.T) {
	h, r, p := nativeConnectedClockFixture(t, "clean")
	r.j.NativeClockAssignmentDigest = ""
	now := time.Now().UTC()
	a := r.j.Work.Assignment
	a.StopNewUnitsAt, a.TerminateAt, a.HandoffDeadline = now.Add(time.Hour), now.Add(2*time.Hour), now.Add(3*time.Hour)
	// The fake peer returns a malicious positive bit for the exact bounded work.
	p.work = r.j.Work
	if err := r.reportReconciliation(context.Background()); err == nil || !errors.Is(err, controllerclient.ErrProtocol) {
		t.Fatal("bounded assignment consumed native omission permission", err)
	}
	if r.j.NativeClockAssignmentDigest != "" {
		t.Fatal("bounded journal acquired omission cache")
	}
	b, err := json.Marshal(r.j)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "native_clock_assignment_digest") {
		t.Fatal("bounded canonical journal acquired optional field")
	}
	// Keep the fixture's active inventory coherent for its normal close only.
	_ = h
}
