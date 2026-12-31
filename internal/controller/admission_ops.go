package controller

import (
	"context"
	"database/sql"

	"hermes/internal/contracts"
)

// WorkerAllowed reports admission under the controller's configured worker
// allowlist. The transport still authenticates the certificate principal.
func (c *Controller) WorkerAllowed(workerID string) bool {
	return c.allowedWorker(workerID)
}

// RegisterWorker records a trusted worker's host and spool observation with its
// exact replay outcome. The transport must authenticate the worker first;
// historical replays precede fresh registration and admission checks.
func (c *Controller) RegisterWorker(ctx context.Context, request contracts.WorkerRegistration) ([]byte, error) {
	return c.mutate(ctx, "worker:"+request.WorkerID, request.RequestID, request, func(tx *sql.Tx) (any, error) {
		return c.registerHost(tx, request)
	})
}

// Poll reserves work for a trusted worker and stores its exact outcome atomically
// with assignment, attempt, resource and spool accounting. Empty polls retain no
// replay outcome. Authentication belongs to the transport.
func (c *Controller) Poll(ctx context.Context, request contracts.PollRequest) ([]byte, error) {
	return c.mutate(ctx, "worker:"+request.WorkerID, request.RequestID, request, func(tx *sql.Tx) (any, error) {
		return c.poll(tx, request)
	})
}
