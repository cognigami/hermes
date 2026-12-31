package controller

import (
	"context"
	"database/sql"
	"errors"

	"hermes/internal/contracts"
)

// WorkerBudgetLookupError identifies a failure of the original native
// reservation lookup, independently of its underlying cause. Begin/commit
// failures remain distinct. The private cause is retained for classification.
type WorkerBudgetLookupError struct{ cause error }

func (e *WorkerBudgetLookupError) Error() string { return "original native reservation unavailable" }
func (e *WorkerBudgetLookupError) Unwrap() error { return e.cause }

// WorkerBudget reads current approval for the original still-held native
// assignment. It neither admits execution nor persists a mutation/replay outcome.
// The caller authenticates the worker and validates its exact query selectors.
func (c *Controller) WorkerBudget(ctx context.Context, worker, session, assignment string) (contracts.HostBudget, error) {
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return contracts.HostBudget{}, err
	}
	defer tx.Rollback()
	budget, err := c.retainedWorkerBudget(tx, worker, session, assignment)
	if err != nil {
		return contracts.HostBudget{}, &WorkerBudgetLookupError{cause: err}
	}
	if err := tx.Commit(); err != nil {
		return contracts.HostBudget{}, err
	}
	return budget, nil
}

func (c *Controller) retainedWorkerBudget(tx *sql.Tx, worker, session, assignment string) (contracts.HostBudget, error) {
	var empty contracts.HostBudget
	a, err := c.bound(tx, contracts.Receipt{SchemaVersion: 1, WorkerID: worker, SessionID: session, AssignmentID: assignment})
	if err != nil {
		return empty, err
	}
	var finite, terminal int
	var final []byte
	if err := tx.QueryRow("SELECT final, (SELECT count(*) FROM finite_members WHERE assignment_id=assignments.id), (SELECT count(*) FROM terminal_evidence WHERE assignment_id=assignments.id) FROM assignments WHERE id=?", assignment).Scan(&final, &finite, &terminal); err != nil {
		return empty, err
	}
	if final != nil || finite != 0 || terminal != 0 || a.Allocation.Validate() != nil {
		return empty, errors.New("original native allocation not held")
	}
	policy, err := c.policy(tx)
	if err != nil {
		return empty, err
	}
	h, ok := approvalForWorker(policy, worker)
	if !ok || policy.Revision < a.PolicyRevision {
		return empty, errors.New("current own host approval unavailable")
	}
	registered, err := c.workerObservation(tx, h)
	if err != nil {
		return empty, err
	}
	if registered.SchemaVersion != 1 || registered.WorkerID != worker || registered.SessionID != session || registered.HostID != h.HostID || registered.GOOS != "darwin" || (registered.Observed.Source != "host_os" && !(policy.AllowSyntheticBackend && registered.Observed.Source == "synthetic_test")) {
		return empty, errors.New("original native registration unavailable")
	}
	var host, owner string
	var resources contracts.ResourceVector
	var exclusive, legacy bool
	if err := tx.QueryRow("SELECT host_id,worker_id,cpu,memory,spool,exclusive,unknown FROM allocation_reservations WHERE assignment_id=?", assignment).Scan(&host, &owner, &resources.CPUMilli, &resources.MemoryBytes, &resources.SpoolBytes, &exclusive, &legacy); err != nil {
		return empty, err
	}
	if host != h.HostID || owner != worker || resources != a.Allocation.Resources || exclusive != a.Allocation.Exclusive || legacy {
		return empty, errors.New("original native reservation differs")
	}
	return c.hostBudget(tx, policy, worker, session)
}
