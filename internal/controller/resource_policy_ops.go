package controller

import (
	"bytes"
	"context"
	"database/sql"
	"slices"

	"hermes/internal/contracts"
)

// ResourcePolicy returns an independent snapshot of the current approved policy.
// Authentication and operator authorization belong to the calling transport.
func (c *Controller) ResourcePolicy(ctx context.Context) (contracts.ResourcePolicy, error) {
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return contracts.ResourcePolicy{}, err
	}
	defer tx.Rollback()
	policy, err := c.policy(tx)
	if err != nil {
		return contracts.ResourcePolicy{}, err
	}
	policy.Hosts = slices.Clone(policy.Hosts)
	policy.Profiles = slices.Clone(policy.Profiles)
	return policy, nil
}

// UpdateResourcePolicy applies a trusted operator's request in the same
// transaction as its replay outcome. Exact replays precede fresh policy checks.
// This in-process operation does not authenticate or authorize its caller.
func (c *Controller) UpdateResourcePolicy(ctx context.Context, request contracts.PolicyRequest) (contracts.Acknowledgment, error) {
	var acknowledgment contracts.Acknowledgment
	body, err := c.mutate(ctx, "operator", request.RequestID, request, func(tx *sql.Tx) (any, error) {
		return c.updateResourcePolicy(tx, request)
	})
	if err != nil {
		return acknowledgment, err
	}
	err = contracts.Decode(bytes.NewReader(body), &acknowledgment)
	return acknowledgment, err
}
