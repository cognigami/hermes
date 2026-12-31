package controller

import (
	"context"
	"database/sql"

	"hermes/internal/contracts"
)

// Submit applies a trusted operator's submission and stores its exact replay
// outcome in the same transaction. Authentication belongs to the transport.
func (c *Controller) Submit(ctx context.Context, request contracts.Submission) ([]byte, error) {
	return c.mutate(ctx, "operator", request.RequestID, request, func(tx *sql.Tx) (any, error) {
		return c.submit(tx, request)
	})
}

// Receive records a receipt bound to its original worker, session and assignment.
// The transport must authenticate that worker before calling this operation.
// Exact replays precede fresh binding checks and return the stored outcome bytes.
func (c *Controller) Receive(ctx context.Context, request contracts.Receipt) ([]byte, error) {
	return c.mutate(ctx, "worker:"+request.WorkerID, request.RequestID, request, func(tx *sql.Tx) (any, error) {
		if _, err := c.bound(tx, request); err != nil {
			return nil, err
		}
		_, err := tx.Exec("UPDATE assignments SET receipt=1 WHERE id=?", request.AssignmentID)
		return contracts.Acknowledgment{SchemaVersion: 1, Received: true}, err
	})
}
