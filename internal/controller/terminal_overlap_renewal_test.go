package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"hermes/internal/contracts"
)

func overlapRenewalFixture(t *testing.T, generic bool) (*fcFixture, contracts.Assignment, contracts.UnitRepairRequest, ManagedSession, contracts.FiniteBundleEnvelope) {
	t.Helper()
	f, _, env := terminalOverlapFixture(t, false)
	a := *env.Bundle.Members[0].Work.Assignment
	prior := terminalOverlapRequest(t, f.c, a)
	if _, err := f.c.RepairUnit(context.Background(), prior); err != nil {
		t.Fatal(err)
	}
	d, err := drNext(t, f, "retired-before-submit-D")
	if err != nil {
		t.Fatal(err)
	}
	denv, err := f.c.FiniteBundle(context.Background(), d.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	if generic {
		if _, err = f.c.ImportFiniteFinal(context.Background(), finiteNoStart(denv, denv.Bundle.Members[0])); err != nil {
			t.Fatal(err)
		}
	} else {
		claimed, _, err := f.c.managedClaimOwner(context.Background(), fixedCPUPlannedKind, d.ID)
		if err != nil {
			t.Fatal(err)
		}
		state := cpuCheckpointPrepare(t, f, claimed)
		state.Uploads[0].Started = true
		if _, err = f.c.saveManagedCPUInput(context.Background(), claimed, state); err != nil {
			t.Fatal(err)
		}
		if _, err = f.c.managedFinish(context.Background(), claimed, nil, nil); err != nil {
			t.Fatal(err)
		}
		setManagedGate(t, f.c, true)
		view, err := f.c.InspectManagedPreparation(context.Background(), d.ID)
		if err != nil || !view.Owner.CanRetire {
			t.Fatal("original D no-submit proof unavailable", view, err)
		}
		if _, err = f.c.RetireManagedPreparation(context.Background(), liveRetireRequest(view)); err != nil {
			t.Fatal(err)
		}
	}
	r := terminalOverlapRequest(t, f.c, a)
	r.RequestID = "fresh-explicit-risk-consent"
	r.TerminalFiniteOverlap.Renewal = &contracts.TerminalFiniteOverlapRenewal{PredecessorRequestID: prior.RequestID, ConsumedAssignmentID: denv.Bundle.Members[0].Work.Assignment.AssignmentID, RetiredOwnerID: d.ID}
	return f, a, r, d, denv
}
func TestTerminalOverlapExplicitRenewalAfterExactPreSubmitRetirement(t *testing.T) {
	f, a, r, _, denv := overlapRenewalFixture(t, false)
	s, err := f.c.UnitStatus(context.Background(), a.RunID, a.Units[0].UnitID)
	if err != nil || s.AttemptsUsed != 1 || s.AttemptLimit != 2 || s.TerminalFiniteOverlapAssignment == "" {
		t.Fatal("retirement silently rearmed/reset consent", s, err)
	}
	if _, err = f.c.RepairUnit(context.Background(), r); err != nil {
		t.Fatal("fresh proof-bound consent rejected", err)
	}
	var approvalBytes []byte
	if err = f.c.db.QueryRow("SELECT manifest FROM terminal_finite_overlap").Scan(&approvalBytes); err != nil {
		t.Fatal(err)
	}
	var approval terminalFiniteApproval
	if err = json.Unmarshal(approvalBytes, &approval); err != nil || approval.Previous == nil || approval.Previous.RequestID != r.TerminalFiniteOverlap.Renewal.PredecessorRequestID {
		t.Fatal("predecessor consent snapshot not retained", err)
	}
	setManagedGate(t, f.c, false)
	d2, err := drNext(t, f, "new-consented-D")
	if err != nil {
		t.Fatal(err)
	}
	d2env, err := f.c.FiniteBundle(context.Background(), d2.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.c.RepairUnit(context.Background(), r); err != nil {
		t.Fatal("fresh consent receipt replay failed", err)
	}
	s, err = f.c.UnitStatus(context.Background(), a.RunID, a.Units[0].UnitID)
	if err != nil || s.AttemptsUsed != 2 || s.AttemptLimit != 2 || len(s.Owners) != 2 || s.TerminalFiniteOverlapRequest != r.RequestID || s.TerminalFiniteOverlapAssignment != d2env.Bundle.Members[0].Work.Assignment.AssignmentID {
		t.Fatal("renewal changed allowance/owners or rearmed twice", s, err)
	}
	var refunded, witnesses int
	if err = f.c.db.QueryRow("SELECT refunded FROM assignment_unit_charges WHERE assignment_id=? AND unit_id=?", denv.Bundle.Members[0].Work.Assignment.AssignmentID, a.Units[0].UnitID).Scan(&refunded); err != nil || refunded != 1 {
		t.Fatal("predecessor charge history lost", err)
	}
	if err = f.c.db.QueryRow("SELECT count(*) FROM demand_replacements WHERE run_id=? AND unit_id=?", a.RunID, a.Units[0].UnitID).Scan(&witnesses); err != nil || witnesses != 2 {
		t.Fatal("consent/witness history lost", witnesses, err)
	}
}
func TestTerminalOverlapRenewalRollbackAndLostReply(t *testing.T) {
	for _, committed := range []bool{false, true} {
		name := "rollback"
		if committed {
			name = "lost-reply"
		}
		t.Run(name, func(t *testing.T) {
			f, _, r, _, _ := overlapRenewalFixture(t, false)
			var before []byte
			if err := f.c.db.QueryRow("SELECT manifest FROM terminal_finite_overlap").Scan(&before); err != nil {
				t.Fatal(err)
			}
			fault := errors.New("synthetic fresh consent commit failure")
			f.c.testCommitBoundary = func(op string, done bool) error {
				if op == "request" && done == committed {
					return fault
				}
				return nil
			}
			if _, err := f.c.RepairUnit(context.Background(), r); !errors.Is(err, fault) {
				t.Fatal(err)
			}
			f.c.testCommitBoundary = nil
			if !committed {
				var after []byte
				var consumed string
				if err := f.c.db.QueryRow("SELECT manifest,consumed_assignment FROM terminal_finite_overlap").Scan(&after, &consumed); err != nil || !bytes.Equal(before, after) || consumed != r.TerminalFiniteOverlap.Renewal.ConsumedAssignmentID {
					t.Fatal("rollback rewrote predecessor or rearmed permission", err)
				}
			}
			if _, err := f.c.RepairUnit(context.Background(), r); err != nil {
				t.Fatal("same renewal request replay/recovery failed", err)
			}
		})
	}
}

func TestTerminalOverlapRenewalRefusesGenericRefundWrongPredecessorAndNewAllowance(t *testing.T) {
	for _, mode := range []string{"generic-refund", "request", "assignment", "owner", "refunded-charge", "proof-kind", "pins", "allowance", "risk", "grant", "token"} {
		t.Run(mode, func(t *testing.T) {
			f, a, r, d, env := overlapRenewalFixture(t, mode == "generic-refund")
			exec := func(q string, args ...any) {
				if _, err := f.c.db.Exec(q, args...); err != nil {
					t.Fatal(err)
				}
			}
			switch mode {
			case "request":
				r.TerminalFiniteOverlap.Renewal.PredecessorRequestID = "wrong-predecessor"
			case "assignment":
				r.TerminalFiniteOverlap.Renewal.ConsumedAssignmentID = "wrong-reservation"
			case "owner":
				r.TerminalFiniteOverlap.Renewal.RetiredOwnerID = "wrong-retired-owner"
			case "refunded-charge":
				exec("UPDATE assignment_unit_charges SET refunded=0 WHERE assignment_id=?", env.Bundle.Members[0].Work.Assignment.AssignmentID)
			case "proof-kind":
				var b []byte
				if err := f.c.db.QueryRow("SELECT manifest FROM terminal_evidence WHERE assignment_id=?", env.Bundle.Members[0].Work.Assignment.AssignmentID).Scan(&b); err != nil {
					t.Fatal(err)
				}
				var proof cpuUnsubmittedExpiryEvidence
				if err := json.Unmarshal(b, &proof); err != nil {
					t.Fatal(err)
				}
				proof.Kind = cpuUnsubmittedStartExpired
				exec("UPDATE terminal_evidence SET manifest=? WHERE assignment_id=?", encoded(proof), env.Bundle.Members[0].Work.Assignment.AssignmentID)
			case "pins":
				var owner ManagedSession
				var b []byte
				if err := f.c.db.QueryRow("SELECT manifest FROM managed_sessions WHERE id!=? AND json_extract(manifest,'$.execution') IS NOT NULL LIMIT 1", d.ID).Scan(&b); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(b, &owner); err != nil {
					t.Fatal(err)
				}
				owner.PreparedSource.Digest = contracts.Hash([]byte("changed original source"))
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
			case "allowance":
				exec("INSERT INTO unit_operational_overrides(run_id,unit_id,extra_attempts) VALUES(?,?,1)", a.RunID, a.Units[0].UnitID)
				fresh := terminalOverlapRequest(t, f.c, a)
				r.ExpectedInspectionToken = fresh.ExpectedInspectionToken
			case "risk":
				r.TerminalFiniteOverlap.AcceptDuplicateExecution = false
			case "grant":
				r.GrantAttempts = 1
			case "token":
				r.ExpectedInspectionToken = contracts.Hash([]byte("stale"))
			}
			if _, err := f.c.RepairUnit(context.Background(), r); err == nil {
				t.Fatal("unsafe fresh consent accepted", mode)
			}
			var consumed string
			if err := f.c.db.QueryRow("SELECT consumed_assignment FROM terminal_finite_overlap WHERE run_id=? AND unit_id=?", a.RunID, a.Units[0].UnitID).Scan(&consumed); err != nil || consumed == "" {
				t.Fatal("rejected renewal rearmed old consent", consumed, err)
			}
		})
	}
}
