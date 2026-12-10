package controller

import (
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

const cpuUnsubmittedStartExpired = "cpu_unsubmitted_start_expired"

var errCPUUnsubmittedExpired = errors.New("CPU start bound expired before submit intent")

func cpuBeforeSubmitIntent(owner ManagedSession) bool {
	return owner.ProviderKind == fixedCPUPlannedKind && (owner.Phase == ManagedSealed || owner.Phase == ManagedStaging || owner.Phase == ManagedStaged)
}
func cpuUnsubmittedInvalid() error {
	return fmt.Errorf("%w: unsubmitted CPU expiry lacks original no-submit proof", ErrManagedInvalid)
}

// Read only the original sealed metadata. Expiry never modifies these windows
// and is not evidence for a submitting, unknown, or verified execution.
func cpuUnsubmittedExpiryPlan(tx *sql.Tx, owner ManagedSession) (kaggle.StagePlan, bool, error) {
	var plan kaggle.StagePlan
	if !cpuBeforeSubmitIntent(owner) {
		return plan, false, nil
	}
	var manifest []byte
	if err := tx.QueryRow("SELECT manifest FROM finite_exports WHERE bundle_id=? AND digest=?", owner.BundleID, owner.BundleDigest).Scan(&manifest); err != nil {
		return plan, false, err
	}
	if err := contracts.Decode(bytes.NewReader(manifest), &plan.Bundle); err != nil {
		return plan, false, err
	}
	plan.Key = owner.StageKey
	plan.WorkersPerSession = owner.WorkersPerSession
	if err := kaggle.ValidateCPUStagePlan(plan); err != nil {
		return plan, false, err
	}
	if plan.Bundle.Bundle.KaggleCPU.OwnerID != owner.ID {
		return plan, false, cpuUnsubmittedInvalid()
	}
	expired := false
	now := time.Now().UTC()
	for _, member := range plan.Bundle.Bundle.Members {
		if !member.Work.Assignment.ExecutionClocksOmitted() && !member.Work.Assignment.StopNewUnitsAt.After(now) {
			expired = true
		}
	}
	return plan, expired, nil
}

type cpuUnsubmittedExpiryEvidence struct {
	SchemaVersion     int                 `json:"schema_version"`
	Kind              string              `json:"kind"`
	OwnerID           string              `json:"owner_id"`
	BundleID          string              `json:"bundle_id"`
	BundleDigest      string              `json:"bundle_digest"`
	AssignmentDigest  string              `json:"assignment_digest"`
	SubmissionKey     string              `json:"submission_key"`
	OperationRevision int64               `json:"operation_revision"`
	StopNewUnitsAt    time.Time           `json:"stop_new_units_at"`
	Source            *contracts.Artifact `json:"source,omitempty"`
	Input             *kaggle.Ref         `json:"input,omitempty"`
}

// Run only in the fenced finish/submit transaction; ANY error must roll the
// entire transaction back. Input-upload/dataset effects may already exist or
// be unknown. They and their protected checkpoints are deliberately untouched.
func (c *Controller) retireCPUUnsubmittedExpiry(tx *sql.Tx, current *ManagedSession, plan kaggle.StagePlan) error {
	if current == nil {
		return cpuUnsubmittedInvalid()
	}
	original, expired, err := cpuUnsubmittedExpiryPlan(tx, *current)
	if err != nil {
		return err
	}
	if !expired || !bytes.Equal(encoded(original), encoded(plan)) {
		return cpuUnsubmittedInvalid()
	}
	return c.retireCPUPreSubmit(tx, current, plan, cpuUnsubmittedStartExpired)
}

// Pure metadata proof shared by expiry, offline inventory and abandonment.
// Local operation authority is checked separately by the caller.
func proveCPUUnsubmitted(tx *sql.Tx, current *ManagedSession, plan kaggle.StagePlan) error {
	if current == nil || !cpuBeforeSubmitIntent(*current) || current.Execution != nil || current.CandidateExecution != nil || current.ExecutionTerminal || current.CollectionComplete || !current.SlotHeld {
		return cpuUnsubmittedInvalid()
	}
	stored, err := managedLoad(tx, current.ID)
	if err != nil {
		return err
	}
	if !cpuBeforeSubmitIntent(stored) || stored.Execution != nil || stored.CandidateExecution != nil || stored.ExecutionTerminal || stored.CollectionComplete || !stored.SlotHeld || stored.ActiveInstance != current.ActiveInstance || stored.OperationRevision != current.OperationRevision || stored.BundleID != current.BundleID || stored.BundleDigest != current.BundleDigest || stored.StageKey != current.StageKey || stored.SubmissionKey != current.SubmissionKey || stored.WorkersPerSession != current.WorkersPerSession || !bytes.Equal(encoded(stored.PreparedSource), encoded(current.PreparedSource)) {
		return cpuUnsubmittedInvalid()
	}
	if stored.Input != nil && (current.Input == nil || *stored.Input != *current.Input) {
		return cpuUnsubmittedInvalid()
	}
	if current.Input != nil && current.Input.Validate() != nil {
		return cpuUnsubmittedInvalid()
	}
	if current.PreparedSource != nil {
		if current.PreparedSource.Validate() != nil {
			return cpuUnsubmittedInvalid()
		}
		if err = artifactExists(tx, *current.PreparedSource); err != nil {
			return err
		}
	}
	original, _, err := cpuUnsubmittedExpiryPlan(tx, stored)
	if err != nil {
		return err
	}
	if !bytes.Equal(encoded(original), encoded(plan)) {
		return cpuUnsubmittedInvalid()
	}
	for _, member := range plan.Bundle.Bundle.Members {
		a := member.Work.Assignment
		var manifest, final []byte
		var receipt int
		if err = tx.QueryRow("SELECT manifest,receipt,final FROM assignments WHERE id=?", a.AssignmentID).Scan(&manifest, &receipt, &final); err != nil {
			return err
		}
		if receipt != 0 || final != nil || !bytes.Equal(manifest, encoded(a)) {
			return cpuUnsubmittedInvalid()
		}
		var contradictions int
		if err = tx.QueryRow(`SELECT (SELECT count(*) FROM execution_reports WHERE assignment_id=?)+(SELECT count(*) FROM resource_failures WHERE assignment_id=?)+(SELECT count(*) FROM candidates WHERE assignment_id=?)+(SELECT count(*) FROM terminal_evidence WHERE assignment_id=?)+(SELECT count(*) FROM assignment_controls WHERE assignment_id=? AND last_grant>0)+(SELECT count(*) FROM finite_member_ack WHERE assignment_id=? AND (reconciliation_revision>0 OR final_digest!='' OR resource_stop_ack!=0))`, a.AssignmentID, a.AssignmentID, a.AssignmentID, a.AssignmentID, a.AssignmentID, a.AssignmentID).Scan(&contradictions); err != nil {
			return err
		}
		if contradictions != 0 {
			return cpuUnsubmittedInvalid()
		}
		var digest string
		if err = tx.QueryRow("SELECT m.assignment_digest FROM finite_members m JOIN finite_exports e ON e.revision=m.export_revision WHERE m.assignment_id=? AND e.digest=?", a.AssignmentID, current.BundleDigest).Scan(&digest); err != nil {
			return err
		}
		if digest != member.AssignmentDigest {
			return cpuUnsubmittedInvalid()
		}
		var count int
		if err = tx.QueryRow("SELECT count(*) FROM members WHERE assignment_id=?", a.AssignmentID).Scan(&count); err != nil {
			return err
		}
		if count != len(a.Units) {
			return cpuUnsubmittedInvalid()
		}
		for _, unit := range a.Units {
			if err = tx.QueryRow("SELECT count(*) FROM members WHERE assignment_id=? AND run_id=? AND unit_id=?", a.AssignmentID, a.RunID, unit.UnitID).Scan(&count); err != nil {
				return err
			}
			if count != 1 {
				return cpuUnsubmittedInvalid()
			}
			if err = tx.QueryRow("SELECT count(*) FROM owners WHERE assignment_id=? AND run_id=? AND unit_id=?", a.AssignmentID, a.RunID, unit.UnitID).Scan(&count); err != nil {
				return err
			}
			if count != 1 {
				return cpuUnsubmittedInvalid()
			}
			var used int
			if err = tx.QueryRow("SELECT attempts FROM unit_attempts WHERE run_id=? AND unit_id=?", a.RunID, unit.UnitID).Scan(&used); err != nil {
				return err
			}
			if used < 1 {
				return cpuUnsubmittedInvalid()
			}
			if err = tx.QueryRow("SELECT count(*) FROM assignment_unit_charges WHERE assignment_id=? AND unit_id=? AND refunded!=0", a.AssignmentID, unit.UnitID).Scan(&count); err != nil {
				return err
			}
			if count != 0 {
				return cpuUnsubmittedInvalid()
			}
		}
		var host, worker string
		var resources contracts.ResourceVector
		var exclusive, unknown bool
		if err = tx.QueryRow("SELECT host_id,worker_id,cpu,memory,spool,exclusive,unknown FROM allocation_reservations WHERE assignment_id=?", a.AssignmentID).Scan(&host, &worker, &resources.CPUMilli, &resources.MemoryBytes, &resources.SpoolBytes, &exclusive, &unknown); err != nil {
			return err
		}
		if host != member.Work.Budget.Approval.HostID || worker != a.WorkerID || resources != a.Allocation.Resources || exclusive != a.Allocation.Exclusive || unknown {
			return cpuUnsubmittedInvalid()
		}
	}
	return nil
}

func (c *Controller) retireCPUPreSubmit(tx *sql.Tx, current *ManagedSession, plan kaggle.StagePlan, reason string) error {
	if current == nil || current.ActiveInstance != c.instance || current.OperationRevision < 1 || (reason != cpuUnsubmittedStartExpired && reason != cpuOperatorAbandonedPreSubmit) {
		return cpuUnsubmittedInvalid()
	}
	if err := proveCPUUnsubmitted(tx, current, plan); err != nil {
		return err
	}
	for _, member := range plan.Bundle.Bundle.Members {
		a := member.Work.Assignment
		proof := encoded(cpuUnsubmittedExpiryEvidence{SchemaVersion: 1, Kind: reason, OwnerID: current.ID, BundleID: current.BundleID, BundleDigest: current.BundleDigest, AssignmentDigest: member.AssignmentDigest, SubmissionKey: current.SubmissionKey, OperationRevision: current.OperationRevision, StopNewUnitsAt: a.StopNewUnitsAt, Source: current.PreparedSource, Input: current.Input})
		if _, err := tx.Exec("INSERT INTO terminal_evidence(assignment_id,manifest,reconciled) VALUES(?,?,1)", a.AssignmentID, proof); err != nil {
			return err
		}
		for _, unit := range a.Units {
			if err := refundAssignmentUnitCharge(tx, a.AssignmentID, a.RunID, unit.UnitID); err != nil {
				return err
			}
		}
		if _, err := tx.Exec("DELETE FROM owners WHERE assignment_id=?", a.AssignmentID); err != nil {
			return err
		}
	}
	current.Phase = ManagedClosed
	current.ClosureReason = reason
	current.SlotHeld = false
	current.ExecutionTerminal = false
	current.CollectionComplete = false
	current.NextDue = time.Now().UTC()
	return nil
}
