package controllerhttp

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"

	"hermes/internal/controller"
)

// Only a registered native worker may read current storage approval for its
// own still-reserved original assignment. This read never admits execution.
func (s *server) workerBudgetRoute(w http.ResponseWriter, r *http.Request, workerID string, worker bool) bool {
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
	budget, err := s.controller.WorkerBudget(r.Context(), workerID, query[0], query[1])
	if err != nil {
		writeWorkerBudgetFailure(w, err)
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

func writeWorkerBudgetFailure(w http.ResponseWriter, err error) {
	var lookup *controller.WorkerBudgetLookupError
	if errors.As(err, &lookup) {
		http.Error(w, "original native reservation unavailable", http.StatusForbidden)
		return
	}
	http.Error(w, "worker budget unavailable", http.StatusServiceUnavailable)
}
