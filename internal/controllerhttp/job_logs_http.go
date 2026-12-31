package controllerhttp

import (
	"encoding/json"
	"errors"
	"net/http"

	"hermes/internal/contracts"
	"hermes/internal/controller"
)

// This route is called after normal mTLS authentication. Late batches retain
// their original assignment binding even if its final report arrived first.
func (s *server) jobLogsRoute(w http.ResponseWriter, r *http.Request, workerID string, worker bool) bool {
	if r.URL.Path != "/v1/job-logs" {
		return false
	}
	if !worker {
		http.Error(w, "worker required", http.StatusForbidden)
		return true
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return true
	}
	r.Body = http.MaxBytesReader(w, r.Body, contracts.MaxMetadataBytes)
	var batch contracts.JobLogBatch
	if err := contracts.Decode(r.Body, &batch); err != nil || batch.Validate() != nil {
		http.Error(w, "invalid job log batch", http.StatusBadRequest)
		return true
	}
	if batch.WorkerID != workerID {
		http.Error(w, "worker certificate/body mismatch", http.StatusForbidden)
		return true
	}
	if err := s.controller.RecordJobLogs(r.Context(), batch); err != nil {
		var binding *controller.JobLogBindingError
		if errors.As(err, &binding) {
			http.Error(w, "job log assignment mismatch", http.StatusForbidden)
		} else {
			http.Error(w, "job log binding unavailable", http.StatusServiceUnavailable)
		}
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(contracts.Acknowledgment{SchemaVersion: contracts.Version, Received: true})
	return true
}
