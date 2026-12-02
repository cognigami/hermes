package controller

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"hermes/internal/contracts"
)

const logicalTerminalAllAccepted = "provider_logical_terminal_all_accepted"

// Only known exact executions with no remaining scientific work may re-enter
// read-only observation from unresolved. This grants no stage/submit/unit rights.
const redundantCPURecoverySQL = `provider_kind='kaggle_cpu4_planned' AND json_extract(manifest,'$.execution') IS NOT NULL AND json_extract(manifest,'$.input') IS NOT NULL AND json_extract(manifest,'$.prepared_source') IS NOT NULL AND NOT EXISTS(SELECT 1 FROM finite_members f JOIN finite_exports e ON e.revision=f.export_revision JOIN members m ON m.assignment_id=f.assignment_id WHERE e.digest=managed_sessions.bundle_digest AND NOT EXISTS(SELECT 1 FROM acceptances a WHERE a.run_id=m.run_id AND a.unit_id=m.unit_id))`

func notebookAllAccepted(tx *sql.Tx, owner ManagedSession) (bool, error) {
	var total, pending int
	err := tx.QueryRow(`SELECT count(*),coalesce(sum(NOT EXISTS(SELECT 1 FROM acceptances a WHERE a.run_id=m.run_id AND a.unit_id=m.unit_id)),0) FROM finite_members f JOIN finite_exports e ON e.revision=f.export_revision JOIN members m ON m.assignment_id=f.assignment_id WHERE e.digest=?`, owner.BundleDigest).Scan(&total, &pending)
	return total > 0 && pending == 0, err
}

// The narrow all-accepted branch does not infer loss, fabricate an SDK final,
// refund an attempt, or claim collection/physical VM destruction. It only settles
// the exact redundant members after already-qualified logical terminal evidence.
func (c *Controller) settleRedundantCPUAccepted(tx *sql.Tx, owner *ManagedSession) (bool, error) {
	if owner.ProviderKind != fixedCPUPlannedKind || !owner.ExecutionTerminal || owner.Execution == nil || owner.Input == nil || owner.PreparedSource == nil {
		return false, nil
	}
	if owner.Execution.Validate() != nil || owner.Input.Validate() != nil || owner.PreparedSource.Validate() != nil {
		return false, fmt.Errorf("%w: redundant execution lacks original binding", ErrManagedInvalid)
	}
	accepted, err := notebookAllAccepted(tx, *owner)
	if err != nil || !accepted {
		return false, err
	}
	rows, err := tx.Query(`SELECT a.id,a.manifest,a.final,coalesce(t.manifest,x'') FROM finite_members f JOIN finite_exports e ON e.revision=f.export_revision JOIN assignments a ON a.id=f.assignment_id LEFT JOIN terminal_evidence t ON t.assignment_id=a.id WHERE e.digest=? ORDER BY a.id`, owner.BundleDigest)
	if err != nil {
		return false, err
	}
	type member struct {
		id                     string
		manifest, final, proof []byte
	}
	var members []member
	for rows.Next() {
		var m member
		if err = rows.Scan(&m.id, &m.manifest, &m.final, &m.proof); err != nil {
			rows.Close()
			return false, err
		}
		members = append(members, m)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return false, err
	}
	if len(members) == 0 {
		return false, errors.New("redundant notebook lacks original members")
	}
	for _, m := range members {
		var assignment contracts.Assignment
		if err = json.Unmarshal(m.manifest, &assignment); err != nil {
			return false, err
		}
		digest, e := contracts.Digest(assignment)
		if e != nil {
			return false, e
		}
		if m.final == nil && len(m.proof) == 0 {
			evidence := encoded(struct {
				Kind, OwnerID, BundleDigest, AssignmentID, AssignmentDigest string
				Execution                                                   any
				Source                                                      contracts.Artifact
			}{logicalTerminalAllAccepted, owner.ID, owner.BundleDigest, m.id, digest, *owner.Execution, *owner.PreparedSource})
			if _, err = tx.Exec("INSERT INTO terminal_evidence(assignment_id,manifest,reconciled) VALUES(?,?,1)", m.id, evidence); err != nil {
				return false, err
			}
		}
		if _, err = tx.Exec("DELETE FROM owners WHERE assignment_id=?", m.id); err != nil {
			return false, err
		}
		// Existing resource accounting excludes this exact final/terminal assignment;
		// keep its immutable allocation_reservations row as original charged history.
		if _, err = tx.Exec("UPDATE terminal_evidence SET reconciled=1 WHERE assignment_id=?", m.id); err != nil {
			return false, err
		}
	}
	owner.Phase = ManagedClosed
	owner.ClosureReason = logicalTerminalAllAccepted
	owner.SlotHeld = false
	owner.NextDue = time.Now().UTC()
	return true, nil
}
