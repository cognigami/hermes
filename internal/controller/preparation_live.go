package controller

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// Child proof is target-scoped: a valid unrelated started claim is retained,
// not treated as whole-root quiescence. Unknown binding metadata fails closed.
func preparationTargetChildren(tx *sql.Tx, owner ManagedSession, plan kaggle.StagePlan) error {
	rows, err := tx.Query("SELECT CASE WHEN length(resources)<=65536 THEN resources END FROM validator_claims INDEXED BY validator_live WHERE exited=0 LIMIT 65")
	if err != nil {
		return err
	}
	var claims []childResources
	for rows.Next() {
		var body []byte
		if err = rows.Scan(&body); err != nil {
			rows.Close()
			return err
		}
		if len(claims) >= 64 || inspectionClaim(body) != nil {
			rows.Close()
			return ErrManagedInvalid
		}
		var record childResources
		if err = json.Unmarshal(body, &record); err != nil {
			rows.Close()
			return err
		}
		claims = append(claims, record)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, claim := range claims {
		// Only validators have a proven candidate→assignment binding here.
		// A well-formed but missing candidate, or an unsupported continuation
		// reference, is unresolved—not positive evidence of unrelated work.
		if claim.Role != "validator" || claim.Reference == owner.ID {
			return ErrManagedInvalid
		}
		var assignment string
		err = tx.QueryRow("SELECT assignment_id FROM candidates WHERE digest=?", claim.Reference).Scan(&assignment)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrManagedInvalid
		}
		if err != nil {
			return err
		}
		for _, m := range plan.Bundle.Bundle.Members {
			if assignment == m.Work.Assignment.AssignmentID {
				return ErrManagedInvalid
			}
		}
	}
	return nil
}

func (c *Controller) InspectManagedPreparation(ctx context.Context, id string) (contracts.PreparationInspection, error) {
	var result contracts.PreparationInspection
	if !validManagedID(id) {
		return result, ErrManagedInvalid
	}
	lifetime, finish, err := c.beginArtifactTransfer(ctx)
	if err != nil {
		return result, err
	}
	defer finish()
	c.managedMu.Lock()
	defer c.managedMu.Unlock()
	result.SchemaVersion = 1
	result.Admission = c.managedPreparationStatusLocked()
	tx, err := c.db.BeginTx(lifetime, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	instance := ""
	if result.Admission.Drained {
		instance = c.instance
	}
	s, err := readPreparationSnapshotForController(tx, id, instance)
	if err != nil {
		return result, err
	}
	result.Owner = s.view
	if result.Owner.OperationState != "" && s.owner.ActiveInstance != "" {
		result.Owner.OperationState = "prior_instance"
		if s.owner.ActiveInstance == c.instance {
			result.Owner.OperationState = "current_instance"
		}
	}
	if !result.Admission.Drained && result.Owner.CanRetire {
		result.Owner.CanRetire = false
		result.Owner.Blocker = "managed_admission_not_drained"
	}
	if len(encoded(result)) > contracts.MaxMetadataBytes {
		return contracts.PreparationInspection{}, ErrManagedInvalid
	}
	return result, nil
}
func validManagedID(id string) bool {
	return len(id) > 0 && len(id) <= 256 && !strings.ContainsAny(id, "/\\\x00\r\n")
}

func (c *Controller) RetireManagedPreparation(ctx context.Context, r contracts.PreparationRetireRequest) (contracts.PreparationRetireResult, error) {
	var empty contracts.PreparationRetireResult
	if err := r.Validate(); err != nil {
		return empty, err
	}
	lifetime, finish, err := c.beginArtifactTransfer(ctx)
	if err != nil {
		return empty, err
	}
	defer finish()
	// Fence remains held through the entire existing mutate COMMIT. Neither
	// resume, a fresh seal nor a new managed action can cross this proof.
	c.managedMu.Lock()
	defer c.managedMu.Unlock()
	if r.ManagedGeneration != c.instance || r.ManagedRevision == nil || *r.ManagedRevision != c.managedRevision || !c.managedClosed || c.managedActive != 0 {
		return empty, ErrManagedPreparationConflict
	}
	return c.retirePreparation(lifetime, r)
}
