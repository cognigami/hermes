package controller

import (
	"context"
	"fmt"
	"hermes/internal/controller/kaggle"
	"io"
	"net"
	"time"
)

// managedOperationError marks an operational failure whose owner update has
// actually committed. An owner returned beside an arbitrary error is NOT proof
// of commit; persistence/invariant failures must not become retryable service IO.
type managedOperationError struct{ cause error }

func (e *managedOperationError) Error() string { return e.cause.Error() }
func (e *managedOperationError) Unwrap() error { return e.cause }

func managedCPUExpectedCause(err error) bool { return managedCPUExpectedOrigin(err, false) }
func managedCPUExpectedOrigin(err error, remoteRead bool) bool {
	if err == nil {
		return false
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		if len(causes) == 0 {
			return false
		}
		for _, cause := range causes {
			if !managedCPUExpectedOrigin(cause, remoteRead) {
				return false
			}
		}
		return true
	}
	switch err.(type) {
	case *kaggle.CPUResponseCloseError, *kaggle.CPUInputLocalError:
		return false
	case *kaggle.CPUDiagnosticSizeError:
		// Optional diagnostic size rejection is operational only. Independent
		// outer read/Close/store siblings still require their own provenance.
		return true
	case *kaggle.CPUInputPUTTransportError:
		// Only the bound PUT owner can promote the private constructed-transport
		// origin after clean local cleanup. Outer siblings remain independent.
		return true
	case *kaggle.CPUInputPUTEOFError:
		// The PUT owner qualifies full-source, source-clean EOF-only IO.
		// Independent outer siblings are still checked individually above.
		return true
	}
	if read, ok := err.(*kaggle.CPUResponseReadError); ok {
		return managedCPUExpectedOrigin(read.Unwrap(), true)
	}
	if remoteRead && (err == io.ErrUnexpectedEOF || err == io.EOF) {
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
			return managedCPUExpectedOrigin(cause, remoteRead)
		}
	}
	for _, expected := range []error{context.Canceled, context.DeadlineExceeded, ErrManagedUnavailable, ErrControllerCapacity, kaggle.ErrAttachmentUnverified, kaggle.ErrSubmissionUnresolved, kaggle.ErrCPUInputUnresolved, kaggle.ErrCursorExpired, kaggle.ErrCPUCapacityRefused} {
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

// RunKaggleCPUSessions advances one original owner, delegating staging,
// submission, collection, claims and accounting to the existing bounded API.
// It does not plan new batches. Nil setup disables the service; a configured
// service requires a positive pace.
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
	return c.runCPUServiceSteps(lifetime, interval, func(step context.Context) (ManagedSession, error) {
		return c.advanceKaggleCPUOwner(step, ownerID, setup, c.CollectManagedOutputs)
	})
}

// Both selected-owner and standing-service workers share the same committed
// operational-error policy, cancellation and bounded cadence.
func (c *Controller) runCPUServiceSteps(lifetime context.Context, interval time.Duration, advance func(context.Context) (ManagedSession, error)) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := lifetime.Err(); err != nil {
			return err
		}
		owner, err := advance(lifetime)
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
