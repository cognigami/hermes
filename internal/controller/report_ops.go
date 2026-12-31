package controller

import (
	"context"
	"database/sql"

	"hermes/internal/contracts"
)

// ReportCandidate records a trusted worker's raw result and its exact replay
// outcome atomically. Raw publication is not canonical acceptance. The transport
// must authenticate the worker before calling this operation.
func (c *Controller) ReportCandidate(ctx context.Context, request contracts.CandidateReport) ([]byte, error) {
	return c.mutate(ctx, "worker:"+request.WorkerID, request.RequestID, request, func(tx *sql.Tx) (any, error) {
		return c.candidate(tx, request)
	})
}

// ReportFinal applies a trusted worker's original-assignment final inventory and
// accounting with its exact replay outcome. Authentication belongs to the
// transport; exact replays precede fresh binding and final-inventory checks.
func (c *Controller) ReportFinal(ctx context.Context, request contracts.FinalReport) ([]byte, error) {
	return c.mutate(ctx, "worker:"+request.WorkerID, request.RequestID, request, func(tx *sql.Tx) (any, error) {
		return c.final(tx, request)
	})
}

// ReportResourceStop records a trusted worker's original-allocation resource
// evidence and exact replay outcome atomically. It does not release ownership or
// reserve a retry. The transport must authenticate the worker first.
func (c *Controller) ReportResourceStop(ctx context.Context, request contracts.ResourceStop) ([]byte, error) {
	return c.mutate(ctx, "worker:"+request.WorkerID, request.RequestID, request, func(tx *sql.Tx) (any, error) {
		return c.resourceStop(tx, request)
	})
}
