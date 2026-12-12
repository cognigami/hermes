package controller

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// This approval is duplicate-execution authority, never terminal evidence. Its
// immutable binding is separate from the automatic clean-HTTP429 observations.
type terminalFiniteBinding struct {
	AssignmentID, AssignmentDigest, OwnerID, BundleDigest string
	Input, Execution                                      kaggle.Ref
	Source                                                contracts.Artifact
}
type terminalFiniteApproval struct {
	RequestID, SpecDigest         string
	AttemptsUsed, AttemptLimit    int
	Bindings                      []terminalFiniteBinding
	PredecessorRequestID          string                  `json:",omitempty"`
	PredecessorConsumedAssignment string                  `json:",omitempty"`
	RetiredOwnerID                string                  `json:",omitempty"`
	Previous                      *terminalFiniteApproval `json:",omitempty"`
}

// A direct operator demand may finish an independent active run. If the run is
// a workflow stage, it must still be that active workflow's current stage.
func terminalFiniteDemand(tx *sql.Tx, run, unit string) (bool, error) {
	var ready bool
	err := tx.QueryRow(`SELECT ready=1 AND NOT EXISTS(SELECT 1 FROM target_controls WHERE kind='run' AND target=? AND action='drain') AND NOT EXISTS(SELECT 1 FROM dependencies d WHERE d.run_id=? AND d.unit_id=? AND NOT EXISTS(SELECT 1 FROM acceptances a WHERE a.run_id=d.run_id AND a.unit_id=d.prerequisite)) FROM run_units WHERE run_id=? AND unit_id=?`, run, run, unit, run, unit).Scan(&ready)
	if err != nil || !ready {
		return false, err
	}
	var workflows bool
	if err = tx.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='workflows')").Scan(&workflows); err != nil || !workflows {
		return ready, err
	}
	var blocked bool
	err = tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM workflow_stages s JOIN workflows w ON w.id=s.workflow_id WHERE s.run_id=? AND (w.state!='active' OR s.ordinal!=w.current_stage))`, run).Scan(&blocked)
	return !blocked, err
}

// Enrollment can be conditional on a future exact logical-terminal observation;
// actual admission always requires it. Neither form invents process-exit proof.
func terminalFiniteBindings(tx *sql.Tx, run, unit string, requireTerminal bool) ([]terminalFiniteBinding, bool, error) {
	rows, err := tx.Query(`SELECT a.id,a.manifest,a.final,f.assignment_digest,e.digest,s.manifest,k.final_digest,EXISTS(SELECT 1 FROM terminal_evidence t WHERE t.assignment_id=a.id)
 FROM owners o JOIN assignments a ON a.id=o.assignment_id LEFT JOIN finite_members f ON f.assignment_id=a.id LEFT JOIN finite_exports e ON e.revision=f.export_revision LEFT JOIN managed_sessions s ON s.bundle_digest=e.digest LEFT JOIN finite_member_ack k ON k.assignment_id=a.id WHERE o.run_id=? AND o.unit_id=? ORDER BY a.id`, run, unit)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var bindings []terminalFiniteBinding
	for rows.Next() {
		var id string
		var original, ownerBytes, final []byte
		var memberDigest, bundle, finalDigest sql.NullString
		var terminal bool
		if err = rows.Scan(&id, &original, &final, &memberDigest, &bundle, &ownerBytes, &finalDigest, &terminal); err != nil {
			return nil, false, err
		}
		if final != nil || terminal || !memberDigest.Valid || !bundle.Valid || !finalDigest.Valid || finalDigest.String != "" || len(ownerBytes) == 0 {
			return nil, false, nil
		}
		var assignment contracts.Assignment
		var owner ManagedSession
		if err = json.Unmarshal(original, &assignment); err != nil {
			return nil, false, err
		}
		if err = json.Unmarshal(ownerBytes, &owner); err != nil {
			return nil, false, err
		}
		digest, err := contracts.Digest(assignment)
		if err != nil {
			return nil, false, err
		}
		if assignment.Validate() != nil || assignment.AssignmentID != id || assignment.RunID != run || digest != memberDigest.String || owner.ProviderKind != fixedCPUPlannedKind || owner.Phase == ManagedClosed || requireTerminal && (!owner.ExecutionTerminal || owner.SlotHeld) || owner.BundleDigest != bundle.String || owner.Input == nil || owner.Input.Validate() != nil || owner.Execution == nil || owner.PreparedSource == nil || owner.Execution.Validate() != nil || owner.PreparedSource.Validate() != nil {
			return nil, false, nil
		}
		bindings = append(bindings, terminalFiniteBinding{AssignmentID: id, AssignmentDigest: digest, OwnerID: owner.ID, BundleDigest: bundle.String, Input: *owner.Input, Execution: *owner.Execution, Source: *owner.PreparedSource})
	}
	return bindings, len(bindings) > 0, rows.Err()
}

func terminalFiniteOverlapUsable(tx *sql.Tx, run, unit string) (terminalFiniteApproval, bool, error) {
	var approval terminalFiniteApproval
	var body []byte
	var consumed sql.NullString
	err := tx.QueryRow("SELECT manifest,consumed_assignment FROM terminal_finite_overlap WHERE run_id=? AND unit_id=?", run, unit).Scan(&body, &consumed)
	if errors.Is(err, sql.ErrNoRows) {
		return approval, false, nil
	}
	if err != nil {
		return approval, false, err
	}
	if err = json.Unmarshal(body, &approval); err != nil {
		return approval, false, err
	}
	if consumed.Valid {
		// Keep the one-shot identity authoritative after consumption. A real
		// no-start refund cannot revive an older automatic-429 witness.
		return approval, false, nil
	}
	var used, candidates int
	var accepted bool
	var spec string
	err = tx.QueryRow(`SELECT n.attempts,d.spec,(SELECT count(*) FROM candidates c WHERE c.run_id=u.run_id AND c.unit_id=u.unit_id),EXISTS(SELECT 1 FROM acceptances a WHERE a.run_id=u.run_id AND a.unit_id=u.unit_id) FROM run_units u JOIN definitions d ON d.unit_id=u.unit_id JOIN unit_attempts n ON n.run_id=u.run_id AND n.unit_id=u.unit_id WHERE u.run_id=? AND u.unit_id=?`, run, unit).Scan(&used, &spec, &candidates, &accepted)
	if err != nil {
		return approval, false, err
	}
	if accepted || candidates != 0 || spec != approval.SpecDigest || used != approval.AttemptsUsed || used >= approval.AttemptLimit {
		return approval, false, nil
	}
	if demand, err := terminalFiniteDemand(tx, run, unit); err != nil || !demand {
		return approval, false, err
	}
	bindings, qualified, err := terminalFiniteBindings(tx, run, unit, true)
	if err != nil || !qualified {
		return approval, false, err
	}
	return approval, bytes.Equal(encoded(bindings), encoded(approval.Bindings)), nil
}

func (c *Controller) approveTerminalFiniteOverlap(tx *sql.Tx, r contracts.UnitRepairRequest, current contracts.UnitStatus) (any, error) {
	if (current.TerminalFiniteOverlapRequest != "" && r.TerminalFiniteOverlap.Renewal == nil) || (current.TerminalFiniteOverlapRequest == "" && r.TerminalFiniteOverlap.Renewal != nil) || current.AcceptedCandidate != "" || current.CandidateCount != 0 || len(current.Owners) == 0 || current.AttemptsUsed < 1 || current.AttemptsUsed >= current.AttemptLimit {
		return nil, ErrUnitRepairUnsafe
	}
	if demand, err := terminalFiniteDemand(tx, r.RunID, r.UnitID); err != nil || !demand {
		if err != nil {
			return nil, err
		}
		return nil, ErrUnitRepairUnsafe
	}
	bindings, qualified, err := terminalFiniteBindings(tx, r.RunID, r.UnitID, false)
	if err != nil {
		return nil, err
	}
	if !qualified || len(bindings) != len(r.TerminalFiniteOverlap.Owners) {
		return nil, ErrUnitRepairUnsafe
	}
	expected := map[string]string{}
	for _, owner := range r.TerminalFiniteOverlap.Owners {
		expected[owner.AssignmentID] = owner.AssignmentDigest
	}
	for _, binding := range bindings {
		if expected[binding.AssignmentID] != binding.AssignmentDigest {
			return nil, ErrUnitRepairUnsafe
		}
	}
	approval := terminalFiniteApproval{RequestID: r.RequestID, SpecDigest: r.SpecDigest, AttemptsUsed: current.AttemptsUsed, AttemptLimit: current.AttemptLimit, Bindings: bindings}
	if renewal := r.TerminalFiniteOverlap.Renewal; renewal != nil {
		if err := validateTerminalOverlapRenewal(tx, r, current, &approval); err != nil {
			return nil, err
		}
		approval.PredecessorRequestID = renewal.PredecessorRequestID
		approval.PredecessorConsumedAssignment = renewal.ConsumedAssignmentID
		approval.RetiredOwnerID = renewal.RetiredOwnerID
		if len(encoded(approval)) > contracts.MaxMetadataBytes {
			return nil, ErrUnitRepairUnsafe
		}
		_, err = tx.Exec("UPDATE terminal_finite_overlap SET request_id=?,manifest=?,consumed_assignment=NULL WHERE run_id=? AND unit_id=? AND request_id=? AND consumed_assignment=?", r.RequestID, encoded(approval), r.RunID, r.UnitID, renewal.PredecessorRequestID, renewal.ConsumedAssignmentID)
	} else {
		_, err = tx.Exec("INSERT INTO terminal_finite_overlap(run_id,unit_id,request_id,manifest) VALUES(?,?,?,?)", r.RunID, r.UnitID, r.RequestID, encoded(approval))
	}
	if err != nil {
		return nil, err
	}
	var pkg string
	if err = tx.QueryRow("SELECT package_id FROM readiness_members WHERE run_id=? AND unit_id=?", r.RunID, r.UnitID).Scan(&pkg); err != nil {
		return nil, err
	}
	if err = enqueueReadyPackage(tx, r.RunID, pkg); err != nil {
		return nil, err
	}
	return c.unitStatus(tx, r.RunID, r.UnitID)
}

func consumeTerminalFiniteOverlap(tx *sql.Tx, run, unit, assignment string) error {
	_, usable, err := terminalFiniteOverlapUsable(tx, run, unit)
	if err != nil || !usable {
		return err
	}
	_, err = tx.Exec("UPDATE terminal_finite_overlap SET consumed_assignment=? WHERE run_id=? AND unit_id=? AND consumed_assignment IS NULL", assignment, run, unit)
	return err
}
