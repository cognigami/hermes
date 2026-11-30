package controller

import (
	"context"
	"fmt"
	"hermes/internal/controller/kaggle"
	"net"
	"time"
)

// managedOperationError marks an operational failure whose owner update has
// actually committed. An owner returned beside an arbitrary error is NOT proof
// of commit; persistence/invariant failures must not become retryable service IO.
type managedOperationError struct{ cause error }

func (e *managedOperationError) Error() string { return e.cause.Error() }
func (e *managedOperationError) Unwrap() error { return e.cause }

func managedCPUExpectedCause(err error) bool {
	if err == nil {
		return false
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		if len(causes) == 0 {
			return false
		}
		for _, cause := range causes {
			if !managedCPUExpectedCause(cause) {
				return false
			}
		}
		return true
	}
	// The protocol alone attaches a body-decode cause to this remote response.
	// Treat that origin atomically; a separate OUTER join still checks every
	// branch above, so HTTP429 cannot conceal a local SQL/invariant failure.
	if _, ok := err.(*kaggle.CPUHTTPError); ok {
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		if cause := wrapped.Unwrap(); cause != nil {
			return managedCPUExpectedCause(cause)
		}
	}
	for _, expected := range []error{context.Canceled, context.DeadlineExceeded, ErrManagedUnavailable, ErrControllerCapacity, kaggle.ErrAttachmentUnverified, kaggle.ErrSubmissionUnresolved, kaggle.ErrCPUInputUnresolved, kaggle.ErrCursorExpired} {
		if err == expected {
			return true
		}
	}
	switch err.(type) {
	case net.Error:
		return true
	}
	return false
}

func managedCPUCommittedPending(err error) bool {
	operation, ok := err.(*managedOperationError)
	return ok && managedCPUExpectedCause(operation.cause)
}

// RunKaggleCPUSessions activates only supplied-input setup. It delegates every
// selection, claim, backoff, artifact and provider operation to the existing
// bounded advance API. It neither manufactures inputs nor releases CPU slots.
// Nil setup disables the service. A configured service requires a positive pace.
func (c *Controller) RunKaggleCPUSessions(ctx context.Context, ownerID string, setup ManagedCPUSetup, interval time.Duration) error {
	if setup == nil {
		return nil
	}
	if ownerID == "" {
		return fmt.Errorf("%w: CPU service owner required", ErrManagedInvalid)
	}
	if interval <= 0 {
		return fmt.Errorf("%w: positive CPU service interval required", ErrManagedInvalid)
	}
	lifetime, finish, err := c.beginArtifactTransfer(ctx)
	if err != nil {
		return err
	}
	defer finish()
	// This short metadata-only snapshot runs under the outer authority WG.
	// Let it finish when Close cancels lifetime; automatic SQL context rollback
	// must not turn an ordinary idle shutdown into an ErrTxDone invariant error.
	owner, e := c.ManagedSession(context.WithoutCancel(lifetime), ownerID)
	if e != nil {
		return e
	}
	if owner.ProviderKind != fixedCPUPlannedKind {
		return fmt.Errorf("%w: CPU service owner kind", ErrManagedInvalid)
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err = lifetime.Err(); err != nil {
			return err
		}
		owner, err := c.advanceKaggleCPUOwner(lifetime, ownerID, setup, c.CollectManagedOutputs)
		// An empty owner means no due work only for the exact claim result. Other
		// authority/DB errors, and unclassified or rejected proposals, stay loud.
		if err != nil && !(owner.ID == "" && err == ErrManagedUnavailable) && !managedCPUCommittedPending(err) {
			return err
		}
		if lifetime.Err() != nil {
			return lifetime.Err()
		}
		select {
		case <-lifetime.Done():
			return lifetime.Err()
		case <-ticker.C:
		}
	}
}
