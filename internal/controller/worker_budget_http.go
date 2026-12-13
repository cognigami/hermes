package controller

import (
	"database/sql"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"net/http"
	"net/url"
)

// Only a registered native worker may read current storage approval for its
// own still-reserved original assignment. This read never admits execution.
func (c *Controller) workerBudgetRoute(w http.ResponseWriter, r *http.Request, workerID string, worker bool) bool {
	if r.URL.Path != "/v1/worker-budget" {
		return false
	}
	if !worker {
		http.Error(w, "worker required", http.StatusForbidden)
		return true
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return true
	}
	query, err := readWorkerBudgetQuery(r)
	if err != nil {
		http.Error(w, "original session and assignment required", http.StatusBadRequest)
		return true
	}
	tx, err := c.db.BeginTx(r.Context(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		http.Error(w, "worker budget unavailable", http.StatusServiceUnavailable)
		return true
	}
	defer tx.Rollback()
	budget, err := c.retainedWorkerBudget(tx, workerID, query[0], query[1])
	if err != nil {
		http.Error(w, "original native reservation unavailable", http.StatusForbidden)
		return true
	}
	if err := tx.Commit(); err != nil {
		http.Error(w, "worker budget unavailable", http.StatusServiceUnavailable)
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(budget)
	return true
}

func readWorkerBudgetQuery(r *http.Request) ([2]string, error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q) != 2 || len(q["session"]) != 1 || len(q["assignment"]) != 1 {
		return [2]string{}, errors.New("invalid query")
	}
	for _, key := range []string{"session", "assignment"} {
		if q.Get(key) == "" || len(q.Get(key)) > 256 {
			return [2]string{}, errors.New("invalid query identity")
		}
	}
	return [2]string{q.Get("session"), q.Get("assignment")}, nil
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
