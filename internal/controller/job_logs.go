package controller

import (
	"encoding/json"
	"log"
	"time"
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
