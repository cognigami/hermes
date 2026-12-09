package contracts

import (
	"errors"
	"time"
	"unicode/utf8"
)

// Job logs are best-effort observations, not durable execution reports. They do
// not use request replay or change assignment/result authority.
const MaxJobLogTextBytes = 4096
const MaxJobLogEntries = 16

type JobLogEntry struct {
	Time time.Time `json:"time"`
	Data string    `json:"data"`
}

type JobLogBatch struct {
	SchemaVersion int           `json:"schema_version"`
	AssignmentID  string        `json:"assignment_id"`
	WorkerID      string        `json:"worker_id"`
	SessionID     string        `json:"session_id"`
	Entries       []JobLogEntry `json:"entries"`
	Dropped       int64         `json:"dropped,omitempty"`
}

func (b JobLogBatch) Validate() error {
	if b.SchemaVersion != Version || !id(b.AssignmentID) || !id(b.WorkerID) || !id(b.SessionID) || b.Dropped < 0 || len(b.Entries) > MaxJobLogEntries || len(b.Entries) == 0 && b.Dropped == 0 {
		return errors.New("invalid job log batch")
	}
	for _, entry := range b.Entries {
		if entry.Time.IsZero() || len(entry.Data) > MaxJobLogTextBytes || !utf8.ValidString(entry.Data) {
			return errors.New("invalid job log entry")
		}
	}
	return nil
}
