package controller

import (
	"database/sql"
	"errors"

	"hermes/internal/contracts"
)

// Native omission is an original connected assignment fact, not permission
// borrowed from a fixed finite/Kaggle profile or inferred from request zeros.
// The agent separately enforces its registered native budget and allocation.
func (c *Controller) nativeClockAuthority(tx *sql.Tx, a contracts.Assignment) (bool, error) {
	if !a.ExecutionClocksOmitted() {
		return false, nil
	}
	var finite int
	if err := tx.QueryRow("SELECT count(*) FROM finite_members WHERE assignment_id=?", a.AssignmentID).Scan(&finite); err != nil {
		return false, err
	}
	if finite != 0 {
		return false, nil
	}
	policy, err := c.policyAt(tx, a.PolicyRevision)
	if err != nil {
		return false, err
	}
	host, ok := approvalForWorker(policy, a.WorkerID)
	if !ok {
		return false, nil
	}
	registered, err := c.workerObservation(tx, host)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if registered.SchemaVersion != 1 || registered.HostID != host.HostID || registered.WorkerID != a.WorkerID || registered.SessionID != a.SessionID || registered.GOOS != "darwin" {
		return false, nil
	}
	return registered.Observed.Source == "host_os" || policy.AllowSyntheticBackend && registered.Observed.Source == "synthetic_test", nil
}
