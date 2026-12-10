package controller

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func preparationFixture(t *testing.T, omitted, checkpoint bool) (*fcFixture, ManagedSession, contracts.FiniteBundleEnvelope) {
	t.Helper()
	f := fcNew(t)
	if omitted {
		f.profile.MaxSessionSeconds = 0
		f.request.StopNewUnitsAt, f.request.TerminateAt, f.request.HandoffDeadline = time.Time{}, time.Time{}, time.Time{}
		if err := f.c.ConfigureKaggleCPUPlanning(context.Background(), f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.runtime}); err != nil {
			t.Fatal(err)
		}
	}
	fcSubmit(t, f.c, "offline-preparation", nil)
	owner, envelope := fcPlan(t, f)
	if checkpoint {
		claimed, action, err := f.c.managedClaimKind(context.Background(), fixedCPUPlannedKind)
		if err != nil || action != "stage" {
			t.Fatal("claim", err)
		}
		state := cpuCheckpointPrepare(t, f, claimed)
		state.Uploads[0].Started = true
		state, err = f.c.saveManagedCPUInput(context.Background(), claimed, state)
		if err != nil {
			t.Fatal(err)
		}
		state.Uploads[0].Token = "PRIVATE-UPLOAD-TOKEN"
		state.Uploads[0].CreateURL = "https://uploads.invalid/private-capability-path?credential=PRIVATE-QUERY"
		if _, err = f.c.saveManagedCPUInput(context.Background(), claimed, state); err != nil {
			t.Fatal(err)
		}
		claimed.ActiveInstance = ""
		tx, err := f.c.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		if err = managedSave(tx, claimed); err != nil {
			t.Fatal(err)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
		owner = claimed
	}
	return f, owner, envelope
}
func preparationRequest(owner contracts.PreparationOwner) contracts.PreparationRetireRequest {
	return contracts.PreparationRetireRequest{SchemaVersion: 1, RequestID: "retire-original", OwnerID: owner.OwnerID, ExpectedInspectionToken: owner.InspectionToken, Reason: cpuOperatorAbandonedPreSubmit}
}
func preparationInspectOne(t *testing.T, root, id string) contracts.PreparationOwner {
	t.Helper()
	inventory, err := InspectPreparations(context.Background(), root, id, "")
	if err != nil || len(inventory.Owners) != 1 {
		t.Fatal("inspect", err)
	}
	return inventory.Owners[0]
}
func TestPreparationRetireBoundedAndClocklessPreservesOriginalsAndRefundsOnce(t *testing.T) {
	for _, omitted := range []bool{false, true} {
		t.Run(map[bool]string{false: "bounded", true: "clockless"}[omitted], func(t *testing.T) {
			f, owner, envelope := preparationFixture(t, omitted, true)
			var originalCheckpoint []byte
			if err := f.c.db.QueryRow("SELECT input_stage FROM managed_sessions WHERE id=?", owner.ID).Scan(&originalCheckpoint); err != nil {
				t.Fatal(err)
			}
			if err := f.c.Close(); err != nil {
				t.Fatal(err)
			}
			before := inspectionSnapshot(t, f.cfg.Root)
			view := preparationInspectOne(t, f.cfg.Root, owner.ID)
			if !view.CanRetire || len(view.Uploads) == 0 || view.Uploads[0].Origin != "https://uploads.invalid" || !view.Uploads[0].HandlePresent {
				t.Fatal("safe retire projection", view.Blocker)
			}
			if strings.Contains(string(encoded(view)), "PRIVATE") || strings.Contains(string(encoded(view)), "private-capability-path") {
				t.Fatal("capability leaked")
			}
			if !reflect.DeepEqual(before, inspectionSnapshot(t, f.cfg.Root)) {
				t.Fatal("read-only inspection changed database")
			}
			r := preparationRequest(view)
			result, err := RetirePreparation(context.Background(), f.cfg.Root, r)
			if err != nil || result.RetiredMembers != len(envelope.Bundle.Members) || result.RefundedUnits != 2 || result.ClosureReason != cpuOperatorAbandonedPreSubmit {
				t.Fatal("retire", result, err)
			}
			replay, err := RetirePreparation(context.Background(), f.cfg.Root, r)
			if err != nil || replay != result {
				t.Fatal("same request did not replay", err)
			}
			r.Reason = "changed body"
			if _, err = RetirePreparation(context.Background(), f.cfg.Root, r); err == nil {
				t.Fatal("changed body reused request")
			}
			p, err := openPreparationRecovery(f.cfg.Root, false)
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()
			tx, err := p.c.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			closed, err := managedLoad(tx, owner.ID)
			if err != nil || closed.Phase != ManagedClosed || closed.SlotHeld || closed.ActiveInstance != "" || closed.ExecutionTerminal || closed.CollectionComplete {
				t.Fatal("invalid closure", err)
			}
			var checkpoint, bundle []byte
			if err = tx.QueryRow("SELECT input_stage FROM managed_sessions WHERE id=?", owner.ID).Scan(&checkpoint); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(checkpoint, originalCheckpoint) {
				t.Fatal("checkpoint changed")
			}
			if err = tx.QueryRow("SELECT manifest FROM finite_exports WHERE bundle_id=?", owner.BundleID).Scan(&bundle); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(bundle, encoded(envelope)) {
				t.Fatal("sealed plan changed")
			}
			for _, m := range envelope.Bundle.Members {
				a := m.Work.Assignment
				var proof []byte
				var reconciled, attempts, refunded, owners int
				if err = tx.QueryRow("SELECT manifest,reconciled FROM terminal_evidence WHERE assignment_id=?", a.AssignmentID).Scan(&proof, &reconciled); err != nil || reconciled != 1 || !strings.Contains(string(proof), cpuOperatorAbandonedPreSubmit) || strings.Contains(string(proof), cpuUnsubmittedStartExpired) {
					t.Fatal("dishonest terminal evidence", err)
				}
				if err = tx.QueryRow("SELECT attempts FROM unit_attempts WHERE run_id=? AND unit_id=?", a.RunID, a.Units[0].UnitID).Scan(&attempts); err != nil || attempts != 0 {
					t.Fatal("refund", attempts, err)
				}
				if err = tx.QueryRow("SELECT refunded FROM assignment_unit_charges WHERE assignment_id=? AND unit_id=?", a.AssignmentID, a.Units[0].UnitID).Scan(&refunded); err != nil || refunded != 1 {
					t.Fatal("charge history", err)
				}
				if err = tx.QueryRow("SELECT count(*) FROM owners WHERE assignment_id=?", a.AssignmentID).Scan(&owners); err != nil || owners != 0 {
					t.Fatal("ownership held", err)
				}
			}
		})
	}
}

func TestPreparationRetireSealedWithoutCheckpointAndRetainsOtherAcceptedWork(t *testing.T) {
	f, owner, _ := preparationFixture(t, false, false)
	// An unrelated accepted run is durable history, not abandonment permission.
	fcSubmit(t, f.c, "accepted-prefix", nil)
	f.request.RequestID = "accepted-prefix-plan"
	f.request.BundleID = "accepted-prefix-bundle"
	_, acceptedBundle := fcPlan(t, f)
	drAcceptMembers(t, f.c, acceptedBundle, 1)
	var acceptedBefore []byte
	if err := f.c.db.QueryRow("SELECT verdict FROM acceptances LIMIT 1").Scan(&acceptedBefore); err != nil {
		t.Fatal(err)
	}
	if err := f.c.Close(); err != nil {
		t.Fatal(err)
	}
	view := preparationInspectOne(t, f.cfg.Root, owner.ID)
	if !view.CanRetire || len(view.Uploads) != 0 {
		t.Fatal("original sealed owner blocked", view.Blocker)
	}
	if _, err := RetirePreparation(context.Background(), f.cfg.Root, preparationRequest(view)); err != nil {
		t.Fatal(err)
	}
	p, err := openPreparationRecovery(f.cfg.Root, false)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var acceptedAfter []byte
	var candidates int
	if err = p.c.db.QueryRow("SELECT verdict FROM acceptances LIMIT 1").Scan(&acceptedAfter); err != nil || !bytes.Equal(acceptedBefore, acceptedAfter) {
		t.Fatal("accepted prefix changed", err)
	}
	if err = p.c.db.QueryRow("SELECT count(*) FROM candidates WHERE state='valid'").Scan(&candidates); err != nil || candidates != 1 {
		t.Fatal("accepted candidate history changed", err)
	}
}

func TestPreparationNoSubmitContradictionsRemainHeld(t *testing.T) {
	for _, kind := range []string{"active", "submitting", "unresolved", "execution", "candidate-execution", "terminal", "collection", "slot", "receipt", "final", "grant", "report", "candidate", "ack", "allocation", "missing-charge", "refunded", "owner-missing"} {
		t.Run(kind, func(t *testing.T) {
			f, owner, envelope := preparationFixture(t, true, true)
			a := envelope.Bundle.Members[0].Work.Assignment
			exec := func(query string, args ...any) {
				t.Helper()
				if _, err := f.c.db.Exec(query, args...); err != nil {
					t.Fatal(err)
				}
			}
			switch kind {
			case "receipt":
				exec("UPDATE assignments SET receipt=1 WHERE id=?", a.AssignmentID)
			case "final":
				exec("UPDATE assignments SET final='{}' WHERE id=?", a.AssignmentID)
			case "grant":
				exec("INSERT INTO assignment_controls VALUES(?,1,?,0,1)", a.AssignmentID, time.Now().UTC().Format(time.RFC3339Nano))
			case "report":
				exec("INSERT INTO execution_reports VALUES(?,'uncertain','{}')", a.AssignmentID)
			case "candidate":
				candidate, _ := singleCandidate(*a, envelope.Bundle.Members[0].Work.Units[0])
				digest, _ := contracts.Digest(candidate)
				exec("INSERT INTO candidates(digest,run_id,unit_id,assignment_id,manifest,output_digest,state) VALUES(?,?,?,?,?,'controlled','pending')", digest, a.RunID, a.Units[0].UnitID, a.AssignmentID, encoded(candidate))
			case "ack":
				exec("UPDATE finite_member_ack SET reconciliation_revision=1 WHERE assignment_id=?", a.AssignmentID)
			case "allocation":
				exec("UPDATE allocation_reservations SET cpu=cpu+1 WHERE assignment_id=?", a.AssignmentID)
			case "missing-charge":
				exec("DELETE FROM assignment_unit_charges WHERE assignment_id=?", a.AssignmentID)
			case "refunded":
				exec("UPDATE assignment_unit_charges SET refunded=1 WHERE assignment_id=?", a.AssignmentID)
			case "owner-missing":
				exec("DELETE FROM owners WHERE assignment_id=?", a.AssignmentID)
			default:
				switch kind {
				case "active":
					owner.ActiveInstance = "interrupted-operation"
				case "submitting":
					owner.Phase = ManagedSubmitting
				case "unresolved":
					owner.Phase = ManagedUnresolved
				case "execution":
					owner.Execution = &kaggle.Ref{Owner: "private", Slug: "execution", Version: 1, Private: true}
				case "candidate-execution":
					owner.CandidateExecution = &kaggle.Ref{Owner: "private", Slug: "candidate", Version: 1, Private: true}
				case "terminal":
					owner.ExecutionTerminal = true
				case "collection":
					owner.CollectionComplete = true
				case "slot":
					owner.SlotHeld = false
				}
				tx, err := f.c.db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				if err = managedSave(tx, owner); err != nil {
					t.Fatal(err)
				}
				if err = tx.Commit(); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.c.Close(); err != nil {
				t.Fatal(err)
			}
			view := preparationInspectOne(t, f.cfg.Root, owner.ID)
			if view.CanRetire {
				t.Fatal("contradiction accepted", kind)
			}
			r := preparationRequest(view)
			if r.ExpectedInspectionToken == "" {
				r.ExpectedInspectionToken = contracts.Hash([]byte("absent-token"))
			}
			if _, err := RetirePreparation(context.Background(), f.cfg.Root, r); err == nil {
				t.Fatal("retired contradiction")
			}
		})
	}
}

func TestPreparationRetireAtomicFaultAndLostReplyReplay(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(map[bool]string{false: "rollback", true: "lost-reply"}[committed], func(t *testing.T) {
			f, owner, _ := preparationFixture(t, false, true)
			if err := f.c.Close(); err != nil {
				t.Fatal(err)
			}
			view := preparationInspectOne(t, f.cfg.Root, owner.ID)
			r := preparationRequest(view)
			p, err := openPreparationRecovery(f.cfg.Root, true)
			if err != nil {
				t.Fatal(err)
			}
			fault := errors.New("synthetic boundary failure")
			p.c.testCommitBoundary = func(op string, done bool) error {
				if op == "request" && done == committed {
					return fault
				}
				return nil
			}
			if _, err = p.c.retirePreparation(context.Background(), r); !errors.Is(err, fault) {
				t.Fatal("missing injected fault", err)
			}
			if err = p.Close(); err != nil {
				t.Fatal(err)
			}
			if !committed {
				again := preparationInspectOne(t, f.cfg.Root, owner.ID)
				if !again.CanRetire || again.InspectionToken != view.InspectionToken {
					t.Fatal("failure changed protected preparation")
				}
			}
			if _, err = RetirePreparation(context.Background(), f.cfg.Root, r); err != nil {
				t.Fatal("reopen retry", err)
			}
		})
	}
}

func TestPreparationInventoryGuardsAndNoCreation(t *testing.T) {
	f, owner, _ := preparationFixture(t, false, false)
	if _, err := InspectPreparations(context.Background(), f.cfg.Root, "", ""); err == nil {
		t.Fatal("live lock accepted")
	}
	if err := f.c.Close(); err != nil {
		t.Fatal(err)
	}
	before := inspectionSnapshot(t, f.cfg.Root)
	view := preparationInspectOne(t, f.cfg.Root, owner.ID)
	r := preparationRequest(view)
	r.ExpectedInspectionToken = contracts.Hash([]byte("stale"))
	if _, err := RetirePreparation(context.Background(), f.cfg.Root, r); err == nil {
		t.Fatal("stale token accepted")
	}
	if !reflect.DeepEqual(before, inspectionSnapshot(t, f.cfg.Root)) {
		t.Fatal("rejected command changed files")
	}
	missing := filepath.Join(t.TempDir(), "missing")
	if _, err := InspectPreparations(context.Background(), missing, "", ""); err == nil {
		t.Fatal("missing root accepted")
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("created root", err)
	}
}

func TestPreparationRecoveryRejectsFutureSchemaAndUnresolvedChildren(t *testing.T) {
	for _, kind := range []string{"version", "column", "children", "missing-table"} {
		t.Run(kind, func(t *testing.T) {
			f, _, _ := preparationFixture(t, false, false)
			switch kind {
			case "version":
				if _, err := f.c.db.Exec("PRAGMA user_version=999"); err != nil {
					t.Fatal(err)
				}
			case "column":
				if _, err := f.c.db.Exec("ALTER TABLE managed_sessions ADD COLUMN future TEXT"); err != nil {
					t.Fatal(err)
				}
			case "missing-table":
				if _, err := f.c.db.Exec("DROP TABLE assignment_controls"); err != nil {
					t.Fatal(err)
				}
			case "children":
				claim, err := f.c.ReserveControllerChild(context.Background(), "validator", "unresolved", contracts.ResourceVector{})
				if err != nil {
					t.Fatal(err)
				}
				if err = claim.Started(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.c.Close(); err != nil {
				t.Fatal(err)
			}
			before := inspectionSnapshot(t, f.cfg.Root)
			for _, write := range []bool{false, true} {
				if p, err := openPreparationRecovery(f.cfg.Root, write); err == nil {
					p.Close()
					t.Fatal("unsafe metadata opened", kind)
				}
			}
			if !reflect.DeepEqual(before, inspectionSnapshot(t, f.cfg.Root)) {
				t.Fatal("guard modified metadata")
			}
		})
	}
}
