package controller

import (
	"context"
	"fmt"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// ManagedTerminalStatus is an opt-in projection. The legacy ManagedSession
// response/manifest is unchanged for strict existing clients. Legacy terminal
// owners without a recorded qualified kind remain explicitly unknown here.
// No provider message, member outcome or retry/resource authority is inferred.
type ManagedTerminalStatus struct {
	SchemaVersion     int                   `json:"schema_version"`
	OwnerID           string                `json:"owner_id"`
	Execution         *kaggle.Ref           `json:"execution,omitempty"`
	ExecutionTerminal bool                  `json:"execution_terminal"`
	StatusKnown       bool                  `json:"status_known"`
	Status            kaggle.TerminalStatus `json:"status,omitempty"`
	ObservedAt        *time.Time            `json:"observed_at,omitempty"`
}

func (s ManagedTerminalStatus) Validate(ownerID string) error {
	if s.SchemaVersion != contracts.Version || s.OwnerID != ownerID || s.StatusKnown != (s.Status != "") || s.Execution != nil && s.Execution.Validate() != nil {
		return fmt.Errorf("%w: terminal status identity", ErrManagedInvalid)
	}
	if s.StatusKnown {
		if !s.Status.Valid() || !s.ExecutionTerminal || s.Execution == nil || s.ObservedAt == nil || s.ObservedAt.IsZero() {
			return fmt.Errorf("%w: unqualified terminal status", ErrManagedInvalid)
		}
	} else if s.ObservedAt != nil {
		return fmt.Errorf("%w: terminal time without known status", ErrManagedInvalid)
	}
	return nil
}

func managedTerminalProjection(owner ManagedSession) ManagedTerminalStatus {
	result := ManagedTerminalStatus{SchemaVersion: contracts.Version, OwnerID: owner.ID, ExecutionTerminal: owner.ExecutionTerminal, StatusKnown: owner.terminalStatus != "", Status: owner.terminalStatus}
	if owner.Execution != nil {
		ref := *owner.Execution
		result.Execution = &ref
	}
	if !owner.terminalObservedAt.IsZero() {
		observed := owner.terminalObservedAt
		result.ObservedAt = &observed
	}
	return result
}

func (c *Controller) ManagedTerminalStatus(ctx context.Context, ownerID string) (ManagedTerminalStatus, error) {
	owner, err := c.ManagedSession(ctx, ownerID)
	if err != nil {
		return ManagedTerminalStatus{}, err
	}
	return managedTerminalProjection(owner), nil
}
