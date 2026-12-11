package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// A decoded, qualified refusal is no execution, not a worker final, physical
// termination or lost-spool assertion. This controller-only evidence is already
// reconciled so generic missing-result reconciliation cannot manufacture loss.
type cpuCapacityRefusalEvidence struct {
	SchemaVersion     int                `json:"schema_version"`
	Kind              string             `json:"kind"`
	OwnerID           string             `json:"owner_id"`
	BundleID          string             `json:"bundle_id"`
	BundleDigest      string             `json:"bundle_digest"`
	AssignmentDigest  string             `json:"assignment_digest"`
	SubmissionKey     string             `json:"submission_key"`
	OperationRevision int64              `json:"operation_revision"`
	Source            contracts.Artifact `json:"source"`
	Input             kaggle.Ref         `json:"input"`
	RetryAfter        time.Duration      `json:"retry_after"`
	RetryAt           time.Time          `json:"retry_at"`
}

func kaggleCPUCapacityRetryAt(tx *sql.Tx) (time.Time, error) {
	var milliseconds int64
	err := tx.QueryRow(`SELECT next_due FROM managed_sessions WHERE capacity_refused=1 AND provider_kind=? ORDER BY next_due DESC,id DESC LIMIT 1`, fixedCPUPlannedKind).Scan(&milliseconds)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, err
	}
	return time.UnixMilli(milliseconds).UTC(), nil
}

// KaggleCPUCapacityRetryAt reads the absolute global cooldown across all owned
// CPU refusals, not only the latest standing ordinal. It opens no payloads.
func (c *Controller) KaggleCPUCapacityRetryAt(ctx context.Context) (time.Time, error) {
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return time.Time{}, err
	}
	defer tx.Rollback()
	return kaggleCPUCapacityRetryAt(tx)
}
func capacityRefusalInvalid() error {
	return fmt.Errorf("%w: contradictory or unbound CPU capacity refusal", ErrManagedInvalid)
}

// retireCPUCapacityRefusal is called only inside the existing fenced owner
// finish transaction via managedFinishAtomic. Its caller MUST roll back the
// whole transaction on any error; ordinary proposal-rejection finish is unsafe.
func (c *Controller) retireCPUCapacityRefusal(tx *sql.Tx, current *ManagedSession, plan kaggle.StagePlan, result kaggle.SubmissionResult) error {
	if current == nil || current.ProviderKind != fixedCPUPlannedKind || current.PreparedSource == nil || current.PreparedSource.Validate() != nil || current.PreparedSource.Size < 1 || current.Input == nil || current.Input.Validate() != nil || current.Execution != nil || current.CandidateExecution != nil || result.Disposition != kaggle.NotDispatched || result.NoDispatchReason != kaggle.CPUCapacityRefusal || result.RetryAfter <= 0 || result.Execution != nil || result.CandidateExecution != nil {
		return capacityRefusalInvalid()
	}
	if err := kaggle.ValidateCPUStagePlan(plan); err != nil {
		return err
	}
	if plan.Key != current.StageKey || plan.WorkersPerSession != current.WorkersPerSession || plan.Bundle.Bundle.BundleID != current.BundleID || plan.Bundle.BundleDigest != current.BundleDigest || plan.Bundle.Bundle.KaggleCPU.OwnerID != current.ID {
		return capacityRefusalInvalid()
	}
	intent := kaggle.SubmissionIntent{Key: current.SubmissionKey, Stage: plan, Input: *current.Input}
	if err := result.Validate(intent); err != nil {
		return err
	}
	stored, err := managedLoad(tx, current.ID)
	if err != nil {
		return err
	}
	if !bytes.Equal(encoded(stored), encoded(current)) {
		return capacityRefusalInvalid()
	}
	if err = artifactExists(tx, *current.PreparedSource); err != nil {
		return err
	}
	var envelope []byte
	if err = tx.QueryRow("SELECT manifest FROM finite_exports WHERE bundle_id=? AND digest=?", current.BundleID, current.BundleDigest).Scan(&envelope); err != nil {
		return err
	}
	if !bytes.Equal(envelope, encoded(plan.Bundle)) {
		return capacityRefusalInvalid()
	}
	var refused bool
	if err = tx.QueryRow("SELECT capacity_refused FROM managed_sessions WHERE id=?", current.ID).Scan(&refused); err != nil {
		return err
	}
	if refused {
		if current.Phase != ManagedClosed || current.SlotHeld || current.ExecutionTerminal || current.CollectionComplete {
			return capacityRefusalInvalid()
		}
	} else if current.Phase != ManagedSubmitting || !current.SlotHeld || current.ExecutionTerminal || current.CollectionComplete || current.ActiveInstance != c.instance || current.OperationRevision < 1 {
		return capacityRefusalInvalid()
	}
	retryAt := current.NextDue
	if !refused {
		retryAt = time.Now().UTC().Add(result.RetryAfter)
		// The existing due index stores milliseconds. Round upward once so recovery
		// neither shortens this bound nor re-bases it from a later restart time.
		if rounded := retryAt.Truncate(time.Millisecond); rounded.Before(retryAt) {
			retryAt = rounded.Add(time.Millisecond)
		}
	}
	proofs := make([][]byte, 0, len(plan.Bundle.Bundle.Members))
	for _, member := range plan.Bundle.Bundle.Members {
		a := member.Work.Assignment
		var manifest, final []byte
		var receipt int
		if err = tx.QueryRow("SELECT manifest,receipt,final FROM assignments WHERE id=?", a.AssignmentID).Scan(&manifest, &receipt, &final); err != nil {
			return err
		}
		if !bytes.Equal(manifest, encoded(a)) || receipt != 0 || final != nil {
			return capacityRefusalInvalid()
		}
		var contradictions int
		if err = tx.QueryRow(`SELECT (SELECT count(*) FROM execution_reports WHERE assignment_id=?)+(SELECT count(*) FROM resource_failures WHERE assignment_id=?)+(SELECT count(*) FROM candidates WHERE assignment_id=?)+(SELECT count(*) FROM assignment_controls WHERE assignment_id=? AND last_grant>0)`, a.AssignmentID, a.AssignmentID, a.AssignmentID, a.AssignmentID).Scan(&contradictions); err != nil {
			return err
		}
		if contradictions != 0 {
			return capacityRefusalInvalid()
		}
		var memberDigest string
		if err = tx.QueryRow(`SELECT m.assignment_digest FROM finite_members m JOIN finite_exports e ON e.revision=m.export_revision WHERE m.assignment_id=? AND e.digest=?`, a.AssignmentID, current.BundleDigest).Scan(&memberDigest); err != nil {
			return err
		}
		if memberDigest != member.AssignmentDigest {
			return capacityRefusalInvalid()
		}
		proof := encoded(cpuCapacityRefusalEvidence{SchemaVersion: 1, Kind: kaggle.CPUCapacityRefusal, OwnerID: current.ID, BundleID: current.BundleID, BundleDigest: current.BundleDigest, AssignmentDigest: member.AssignmentDigest, SubmissionKey: current.SubmissionKey, OperationRevision: current.OperationRevision, Source: *current.PreparedSource, Input: *current.Input, RetryAfter: result.RetryAfter, RetryAt: retryAt})
		var prior []byte
		var reconciled int
		err = tx.QueryRow("SELECT manifest,reconciled FROM terminal_evidence WHERE assignment_id=?", a.AssignmentID).Scan(&prior, &reconciled)
		if refused {
			if err != nil || reconciled != 1 || !bytes.Equal(prior, proof) {
				return capacityRefusalInvalid()
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			if err != nil {
				return err
			}
			return capacityRefusalInvalid()
		}
		var members int
		if err = tx.QueryRow("SELECT count(*) FROM members WHERE assignment_id=?", a.AssignmentID).Scan(&members); err != nil {
			return err
		}
		if members != len(a.Units) {
			return capacityRefusalInvalid()
		}
		for _, unit := range a.Units {
			if err = tx.QueryRow("SELECT count(*) FROM members WHERE assignment_id=? AND run_id=? AND unit_id=?", a.AssignmentID, a.RunID, unit.UnitID).Scan(&members); err != nil {
				return err
			}
			if members != 1 {
				return capacityRefusalInvalid()
			}
			var owners int
			err = tx.QueryRow("SELECT count(*) FROM owners WHERE run_id=? AND unit_id=? AND assignment_id=?", a.RunID, unit.UnitID, a.AssignmentID).Scan(&owners)
			if err != nil {
				return err
			}
			if refused {
				if owners != 0 {
					return capacityRefusalInvalid()
				}
			} else {
				if owners != 1 {
					return capacityRefusalInvalid()
				}
				var attempts int
				if err = tx.QueryRow("SELECT attempts FROM unit_attempts WHERE run_id=? AND unit_id=?", a.RunID, unit.UnitID).Scan(&attempts); err != nil {
					return err
				}
				if attempts < 1 {
					return capacityRefusalInvalid()
				}
			}
		}
		var host, worker string
		var resources contracts.ResourceVector
		var exclusive, unknown bool
		if err = tx.QueryRow("SELECT host_id,worker_id,cpu,memory,spool,exclusive,unknown FROM allocation_reservations WHERE assignment_id=?", a.AssignmentID).Scan(&host, &worker, &resources.CPUMilli, &resources.MemoryBytes, &resources.SpoolBytes, &exclusive, &unknown); err != nil {
			return err
		}
		if host != member.Work.Budget.Approval.HostID || worker != a.WorkerID || resources != a.Allocation.Resources || exclusive != a.Allocation.Exclusive || unknown {
			return capacityRefusalInvalid()
		}
		proofs = append(proofs, proof)
	}
	if refused {
		return nil
	} // Exact original proof: no second refund or extended cooldown.
	for i, member := range plan.Bundle.Bundle.Members {
		a := member.Work.Assignment
		if _, err = tx.Exec("INSERT INTO terminal_evidence(assignment_id,manifest,reconciled) VALUES(?,?,1)", a.AssignmentID, proofs[i]); err != nil {
			return err
		}
		for _, unit := range a.Units {
			if err = refundAssignmentUnitCharge(tx, a.AssignmentID, a.RunID, unit.UnitID); err != nil {
				return err
			}
			// This exact qualified provider refusal never admitted execution.
			// Preserve the same one-computation permission, original pins and
			// witness history. No other refund/final path can re-arm it.
			if _, err = tx.Exec("UPDATE terminal_finite_overlap SET consumed_assignment=NULL WHERE run_id=? AND unit_id=? AND consumed_assignment=?", a.RunID, unit.UnitID, a.AssignmentID); err != nil {
				return err
			}
		}
		if _, err = tx.Exec("DELETE FROM owners WHERE assignment_id=?", a.AssignmentID); err != nil {
			return err
		}
		if err = c.reconcileResourceAssignment(tx, a.AssignmentID); err != nil {
			return err
		}
	}
	if _, err = tx.Exec("UPDATE managed_sessions SET capacity_refused=1 WHERE id=?", current.ID); err != nil {
		return err
	}
	current.Phase = ManagedClosed
	current.SlotHeld = false
	current.ExecutionTerminal = false
	current.CollectionComplete = false
	current.NextDue = retryAt
	return nil
}
