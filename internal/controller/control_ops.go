package controller

import (
	"context"
	"database/sql"
	"encoding/json"

	"hermes/internal/contracts"
)

// RequestControl applies an authenticated operator's intent with its original
// replay outcome. These in-process operations do not authenticate their caller.
func (c *Controller) RequestControl(ctx context.Context, request contracts.ControlRequest) ([]byte, error) {
	return c.mutate(ctx, "operator", request.RequestID, request, func(tx *sql.Tx) (any, error) {
		return c.control(tx, request)
	})
}

func (c *Controller) ResolveLostSpool(ctx context.Context, request contracts.LostSpoolResolution) ([]byte, error) {
	return c.mutate(ctx, "operator", request.RequestID, request, func(tx *sql.Tx) (any, error) {
		return c.resolveLostSpool(tx, request)
	})
}

func (c *Controller) AcknowledgeControl(ctx context.Context, request contracts.ControlAck) ([]byte, error) {
	return c.mutate(ctx, "worker:"+request.WorkerID, request.RequestID, request, func(tx *sql.Tx) (any, error) {
		return c.ackControl(tx, request)
	})
}

func (c *Controller) Reconcile(ctx context.Context, request contracts.ReconcileRequest) ([]byte, error) {
	return c.mutate(ctx, "worker:"+request.WorkerID, request.RequestID, request, func(tx *sql.Tx) (any, error) {
		return c.reconcile(tx, request)
	})
}

// PollControl reads only the original assignment's current control. Unlike a
// mutation, it neither persists a request outcome nor commits authority changes.
func (c *Controller) PollControl(ctx context.Context, request contracts.Receipt) ([]byte, error) {
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	result, err := c.assignmentControl(tx, request)
	if err != nil {
		return nil, err
	}
	return json.Marshal(result)
}
