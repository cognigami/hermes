package controller

import (
	"database/sql"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"hermes/internal/contracts"
)

// jobLog is intentionally separate from execution reports: normal deployment
// log retention owns these observations, not the SQLite acceptance catalogue.
type jobLog struct {
	Event           string          `json:"event"`
	Backend         string          `json:"backend"`
	ReceivedAt      time.Time       `json:"received_at"`
	RunID           string          `json:"run_id,omitempty"`
	AssignmentID    string          `json:"assignment_id,omitempty"`
	WorkerID        string          `json:"worker_id,omitempty"`
	SessionID       string          `json:"session_id,omitempty"`
	PackageDigest   string          `json:"package_digest,omitempty"`
	OwnerID         string          `json:"owner_id,omitempty"`
	NotebookOwner   string          `json:"notebook_owner,omitempty"`
	NotebookSlug    string          `json:"notebook_slug,omitempty"`
	NotebookVersion int64           `json:"notebook_version,omitempty"`
	Stream          string          `json:"stream,omitempty"`
	Time            *time.Time      `json:"time,omitempty"`
	ProviderTime    json.RawMessage `json:"provider_time,omitempty"`
	Data            string          `json:"data,omitempty"`
	Reason          string          `json:"reason,omitempty"`
	Dropped         int64           `json:"dropped_bytes,omitempty"`
	HTTPStatus      int             `json:"http_status,omitempty"`
}

func writeJobLog(event jobLog) {
	event.ReceivedAt = time.Now().UTC()
	body, err := json.Marshal(event)
	if err != nil {
		// Event content must never be printed as an error or a format string.
		log.Print("job log encoding failed")
		return
	}
	log.Print(string(body))
}

// This route is called after normal mTLS authentication. Late batches retain
// their original assignment binding even if its final report arrived first.
func (c *Controller) jobLogsRoute(w http.ResponseWriter, r *http.Request, workerID string, worker bool) bool {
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
	tx, err := c.db.BeginTx(r.Context(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		http.Error(w, "job log binding unavailable", http.StatusServiceUnavailable)
		return true
	}
	a, err := c.bound(tx, contracts.Receipt{SchemaVersion: batch.SchemaVersion, AssignmentID: batch.AssignmentID, WorkerID: batch.WorkerID, SessionID: batch.SessionID})
	_ = tx.Rollback()
	if err != nil {
		http.Error(w, "job log assignment mismatch", http.StatusForbidden)
		return true
	}
	base := jobLog{Event: "job_log", Backend: "native", RunID: a.RunID, AssignmentID: a.AssignmentID, WorkerID: a.WorkerID, SessionID: a.SessionID, PackageDigest: a.PackageDigest, Stream: "stderr"}
	for _, entry := range batch.Entries {
		event := base
		event.Time, event.Data = &entry.Time, entry.Data
		writeJobLog(event)
	}
	if batch.Dropped > 0 {
		base.Event, base.Reason, base.Dropped = "job_log_gap", "agent_buffer_or_delivery_limit", batch.Dropped
		writeJobLog(base)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(contracts.Acknowledgment{SchemaVersion: contracts.Version, Received: true})
	return true
}
