package controller

import (
	"context"
	"database/sql"

	"hermes/internal/contracts"
)

// JobLogBindingError preserves original-assignment lookup failure separately
// from transaction acquisition failure, without exposing its cause in HTTP.
type JobLogBindingError struct{ cause error }

func (e *JobLogBindingError) Error() string { return "job log assignment mismatch" }
func (e *JobLogBindingError) Unwrap() error { return e.cause }

// RecordJobLogs binds a validated observation batch to its original assignment.
// Authentication and certificate/body matching belong to the caller. Batches
// remain observations, including late/repeated batches; no replay or authority
// mutation is introduced, and no transaction spans log emission.
func (c *Controller) RecordJobLogs(ctx context.Context, batch contracts.JobLogBatch) error {
	if err := batch.Validate(); err != nil {
		return err
	}
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	a, err := c.bound(tx, contracts.Receipt{SchemaVersion: batch.SchemaVersion, AssignmentID: batch.AssignmentID, WorkerID: batch.WorkerID, SessionID: batch.SessionID})
	_ = tx.Rollback()
	if err != nil {
		return &JobLogBindingError{cause: err}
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
	return nil
}
