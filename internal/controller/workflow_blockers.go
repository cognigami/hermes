package controller

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"

	"hermes/internal/contracts"
)

const workflowReasonLimit = 4096

// WorkflowStatusForServer projects the current waiting reason using server-local
// approval availability. The projection never changes recorded workflow state or
// cached request outcomes.
func (c *Controller) WorkflowStatusForServer(ctx context.Context, id string, approvalAvailable bool) (contracts.WorkflowStatus, error) {
	return c.readWorkflowStatus(ctx, id, !approvalAvailable)
}

// The response view is deliberately separate from workflowStatus: request
// outcomes and continuation intents must never cache transient waiting reasons.
func (c *Controller) readWorkflowStatus(ctx context.Context, id string, approvalUnavailable bool) (contracts.WorkflowStatus, error) {
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return contracts.WorkflowStatus{}, err
	}
	defer tx.Rollback()
	s, err := workflowStatus(tx, id)
	if err != nil || s.State != "active" || s.Reason != "" {
		return s, err
	}
	prefix := ""
	if approvalUnavailable {
		prefix = "workflow adapter unavailable: no server approval"
	}
	s.Reason, err = c.workflowWaitingReason(tx, s.RunID, prefix)
	return s, err
}

func (c *Controller) workflowWaitingReason(tx *sql.Tx, run, prefix string) (string, error) {
	rows, err := tx.Query(`SELECT u.unit_id FROM run_units u WHERE u.run_id=? AND NOT EXISTS(SELECT 1 FROM acceptances a WHERE a.run_id=u.run_id AND a.unit_id=u.unit_id) ORDER BY u.unit_id LIMIT ?`, run, contracts.MaxUnits+1)
	if err != nil {
		return "", err
	}
	var units []string
	for rows.Next() {
		var unit string
		if err = rows.Scan(&unit); err != nil {
			rows.Close()
			return "", err
		}
		units = append(units, unit)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return "", err
	}
	if len(units) > contracts.MaxUnits {
		return "", errors.New("current workflow graph exceeds unit bound")
	}
	// Reuse the inspection facts, including their localized blockers. This is
	// bounded current-stage metadata work, not a scheduler classification pass
	// or a read/hash of candidate, decision, settings or historical payloads.
	examples := map[string]string{}
	pending := 0
	for _, unit := range units {
		facts, err := c.unitSchedulingFacts(tx, run, unit)
		if err != nil {
			return "", err
		}
		if facts.AcceptedCandidate != "" {
			continue
		}
		pending++
		example := fmt.Sprintf("unit %q (attempts %d/%d", unit, facts.AttemptsUsed, facts.AttemptLimit)
		if facts.Owner != nil {
			example += ", owner " + facts.Owner.State
		}
		example += ")"
		for _, blocker := range facts.Blockers {
			if _, found := examples[blocker]; !found {
				examples[blocker] = example
			}
		}
	}
	if pending == 0 {
		return prefix, nil
	}
	var reason strings.Builder
	if prefix != "" {
		reason.WriteString(prefix)
		reason.WriteString("; ")
	}
	fmt.Fprintf(&reason, "awaiting %d current-stage unit acceptances", pending)
	keys := make([]string, 0, len(examples))
	for blocker := range examples {
		keys = append(keys, blocker)
	}
	sort.Strings(keys)
	const omitted = "; additional blockers omitted"
	for _, blocker := range keys {
		fragment := "; " + examples[blocker] + ": " + blocker
		if reason.Len()+len(fragment)+len(omitted) > workflowReasonLimit {
			reason.WriteString(omitted)
			break
		}
		reason.WriteString(fragment)
	}
	return reason.String(), nil
}
