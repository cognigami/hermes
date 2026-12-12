package controller

import (
	"bytes"
	"database/sql"
	"encoding/json"

	"hermes/internal/contracts"
)

// Renewal is a NEW explicit risk consent after exact operator pre-submit
// retirement—not a generic refund exception, budget grant or automatic re-arm.
func validateTerminalOverlapRenewal(tx *sql.Tx, r contracts.UnitRepairRequest, current contracts.UnitStatus, next *terminalFiniteApproval) error {
	q := r.TerminalFiniteOverlap.Renewal
	if q == nil || current.TerminalFiniteOverlapRequest != q.PredecessorRequestID || current.TerminalFiniteOverlapAssignment != q.ConsumedAssignmentID {
		return ErrUnitRepairUnsafe
	}
	var body []byte
	var consumed sql.NullString
	if err := tx.QueryRow("SELECT manifest,consumed_assignment FROM terminal_finite_overlap WHERE run_id=? AND unit_id=?", r.RunID, r.UnitID).Scan(&body, &consumed); err != nil {
		return err
	}
	var prior terminalFiniteApproval
	if json.Unmarshal(body, &prior) != nil || !consumed.Valid || consumed.String != q.ConsumedAssignmentID || prior.RequestID != q.PredecessorRequestID || prior.SpecDigest != next.SpecDigest || prior.AttemptsUsed != next.AttemptsUsed || prior.AttemptLimit != next.AttemptLimit || !bytes.Equal(encoded(prior.Bindings), encoded(next.Bindings)) {
		return ErrUnitRepairUnsafe
	}
	owner, err := managedLoad(tx, q.RetiredOwnerID)
	if err != nil {
		return err
	}
	if owner.ProviderKind != fixedCPUPlannedKind || owner.Phase != ManagedClosed || owner.ClosureReason != cpuOperatorAbandonedPreSubmit || owner.SlotHeld || owner.Execution != nil || owner.CandidateExecution != nil || owner.ExecutionTerminal || owner.CollectionComplete {
		return ErrUnitRepairUnsafe
	}
	var proofBytes, manifest, final []byte
	var reconciled, receipt int
	if err = tx.QueryRow("SELECT t.manifest,t.reconciled,a.manifest,a.receipt,a.final FROM terminal_evidence t JOIN assignments a ON a.id=t.assignment_id WHERE a.id=?", q.ConsumedAssignmentID).Scan(&proofBytes, &reconciled, &manifest, &receipt, &final); err != nil {
		return err
	}
	var proof cpuUnsubmittedExpiryEvidence
	var a contracts.Assignment
	if json.Unmarshal(proofBytes, &proof) != nil || contracts.Decode(bytes.NewReader(manifest), &a) != nil || a.Validate() != nil {
		return ErrUnitRepairUnsafe
	}
	digest, err := contracts.Digest(a)
	if err != nil {
		return err
	}
	if reconciled != 1 || receipt != 0 || final != nil || proof.SchemaVersion != 1 || proof.Kind != cpuOperatorAbandonedPreSubmit || proof.OwnerID != owner.ID || proof.BundleID != owner.BundleID || proof.BundleDigest != owner.BundleDigest || proof.AssignmentDigest != digest || proof.SubmissionKey != owner.SubmissionKey || proof.OperationRevision != owner.OperationRevision || !proof.StopNewUnitsAt.Equal(a.StopNewUnitsAt) || !bytes.Equal(encoded(proof.Source), encoded(owner.PreparedSource)) || !bytes.Equal(encoded(proof.Input), encoded(owner.Input)) || a.AssignmentID != q.ConsumedAssignmentID || a.RunID != r.RunID {
		return ErrUnitRepairUnsafe
	}
	var memberDigest string
	if err = tx.QueryRow("SELECT f.assignment_digest FROM finite_members f JOIN finite_exports e ON e.revision=f.export_revision WHERE f.assignment_id=? AND e.digest=?", a.AssignmentID, owner.BundleDigest).Scan(&memberDigest); err != nil {
		return err
	}
	if memberDigest != digest {
		return ErrUnitRepairUnsafe
	}
	var run string
	var used, refunded int
	if err = tx.QueryRow("SELECT run_id,used_at_issue,refunded FROM assignment_unit_charges WHERE assignment_id=? AND unit_id=?", a.AssignmentID, r.UnitID).Scan(&run, &used, &refunded); err != nil {
		return err
	}
	if run != r.RunID || used != prior.AttemptsUsed+1 || refunded != 1 {
		return ErrUnitRepairUnsafe
	}
	matched := false
	for _, u := range a.Units {
		matched = matched || u.UnitID == r.UnitID && u.SpecDigest == r.SpecDigest
	}
	if !matched {
		return ErrUnitRepairUnsafe
	}
	var contradictions int
	if err = tx.QueryRow(`SELECT (SELECT count(*) FROM owners WHERE assignment_id=?)+(SELECT count(*) FROM candidates WHERE assignment_id=?)+(SELECT count(*) FROM execution_reports WHERE assignment_id=?)+(SELECT count(*) FROM resource_failures WHERE assignment_id=?)+(SELECT count(*) FROM assignment_controls WHERE assignment_id=? AND last_grant>0)+(SELECT count(*) FROM finite_member_ack WHERE assignment_id=? AND (reconciliation_revision>0 OR final_digest!='' OR resource_stop_ack!=0))`, a.AssignmentID, a.AssignmentID, a.AssignmentID, a.AssignmentID, a.AssignmentID, a.AssignmentID).Scan(&contradictions); err != nil {
		return err
	}
	if contradictions != 0 {
		return ErrUnitRepairUnsafe
	}
	next.Previous = &prior
	return nil
}
