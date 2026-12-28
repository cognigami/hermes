package controller

import (
	"context"
	"fmt"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

const notebookReasonUnavailable = "No classified provider failure reason is available for this original execution."

// ManagedFailureStatus is a separate opt-in diagnostic view: neither legacy
// owner JSON nor the terminal-status projection gains unknown fields. Only a
// validated enum and static wording cross this boundary, never provider prose.
// The reason is notebook-level and cannot grant retries/resources/member blame.
type ManagedFailureStatus struct {
	SchemaVersion  int                          `json:"schema_version"`
	Terminal       ManagedTerminalStatus        `json:"terminal"`
	ReasonRecorded bool                         `json:"reason_recorded"`
	Reason         kaggle.NotebookFailureReason `json:"reason,omitempty"`
	Summary        string                       `json:"summary"`
}

func (s ManagedFailureStatus) Validate(ownerID string) error {
	if s.SchemaVersion != contracts.Version || s.Terminal.Validate(ownerID) != nil || s.ReasonRecorded != (s.Reason != "") {
		return fmt.Errorf("%w: notebook failure identity", ErrManagedInvalid)
	}
	want := notebookReasonUnavailable
	if s.ReasonRecorded {
		if !s.Reason.Valid() || !s.Terminal.StatusKnown || s.Terminal.Status != kaggle.TerminalError {
			return fmt.Errorf("%w: unqualified notebook failure reason", ErrManagedInvalid)
		}
		want = s.Reason.Summary()
	}
	if s.Summary != want {
		return fmt.Errorf("%w: non-static notebook failure summary", ErrManagedInvalid)
	}
	return nil
}

func managedFailureProjection(owner ManagedSession) ManagedFailureStatus {
	result := ManagedFailureStatus{SchemaVersion: contracts.Version, Terminal: managedTerminalProjection(owner), ReasonRecorded: owner.failureReason != "", Reason: owner.failureReason, Summary: notebookReasonUnavailable}
	if result.ReasonRecorded {
		result.Summary = result.Reason.Summary()
	}
	return result
}

func (c *Controller) ManagedFailureStatus(ctx context.Context, ownerID string) (ManagedFailureStatus, error) {
	owner, err := c.ManagedSession(ctx, ownerID)
	if err != nil {
		return ManagedFailureStatus{}, err
	}
	return managedFailureProjection(owner), nil
}
