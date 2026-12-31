package controller

import (
	"context"
	"io"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// ManagedLogReadStage identifies only failures before the provider log read.
// Provider ReadLogs outcomes retain their original error identity and provenance.
type ManagedLogReadStage uint8

const (
	ManagedLogReadOwner ManagedLogReadStage = iota + 1
	ManagedLogReadSource
	ManagedLogReadCanceled
)

// ManagedLogReadError preserves a pre-read cause with safe operation wording.
// A Source failure with no cause means no source/provider was configured.
type ManagedLogReadError struct {
	Stage ManagedLogReadStage
	cause error
}

func (e *ManagedLogReadError) Error() string {
	switch e.Stage {
	case ManagedLogReadOwner:
		return "managed log owner unavailable"
	case ManagedLogReadSource:
		return "managed log source unavailable"
	default:
		return "managed log read canceled"
	}
}
func (e *ManagedLogReadError) Unwrap() error { return e.cause }

// ReadManagedLogs observes one validated original execution. The trusted caller
// owns authentication, transfer admission, deadlines and output framing/limits.
// No provider discovery, retry or managed-owner mutation is performed here.
func (c *Controller) ReadManagedLogs(ctx context.Context, ownerID string, source ManagedLogSource, onLog func(kaggle.CPULogEntry) error) (string, error) {
	owner, err := c.managedLogOwner(ctx, ownerID)
	if err != nil {
		return "", &ManagedLogReadError{Stage: ManagedLogReadOwner, cause: err}
	}
	return readManagedLogs(ctx, owner, source, onLog)
}

// The already-loaded source phase keeps the cancellation gate and execution
// snapshot together, before a callback receives its separate owner copy.
func readManagedLogs(ctx context.Context, owner ManagedSession, source ManagedLogSource, onLog func(kaggle.CPULogEntry) error) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", &ManagedLogReadError{Stage: ManagedLogReadCanceled, cause: err}
	}
	exact := *owner.Execution
	if source == nil {
		return "", &ManagedLogReadError{Stage: ManagedLogReadSource}
	}
	provider, err := source(ctx, managedOwnerCopy(owner))
	if err != nil || provider == nil {
		return "", &ManagedLogReadError{Stage: ManagedLogReadSource, cause: err}
	}
	return provider.ReadLogs(ctx, exact, onLog)
}

type ManagedOutputArchiveStage uint8

const (
	ManagedOutputArchiveBinding ManagedOutputArchiveStage = iota + 1
	ManagedOutputArchiveSource
	ManagedOutputArchiveDownload
)

// ManagedOutputArchiveError preserves binding/source/download stage and the
// exact underlying cause without printing potentially capability-bearing text.
type ManagedOutputArchiveError struct {
	Stage ManagedOutputArchiveStage
	cause error
}

func (e *ManagedOutputArchiveError) Error() string {
	switch e.Stage {
	case ManagedOutputArchiveBinding:
		return "original output archive binding unavailable"
	case ManagedOutputArchiveSource:
		return "original output archive source unavailable"
	default:
		return "original output archive download unavailable"
	}
}
func (e *ManagedOutputArchiveError) Unwrap() error { return e.cause }

// ManagedOutputArchiveRead transfers content closure to the caller. Admission,
// cancellation, HTTP interruption, copy/Close handling and trailers remain with
// that caller, independently of these original-source response metadata fields.
type ManagedOutputArchiveRead struct {
	Content                  io.ReadCloser
	PublicationPrefix        string
	MemoryDiagnosticsVersion int
}

// OpenManagedOutputArchive opens the original exact-version archive only after
// validating its owner/action/source binding. The trusted caller validates the
// request and owns authentication, admission and the full streaming lifetime.
func (c *Controller) OpenManagedOutputArchive(ctx context.Context, request contracts.OutputArchiveRequest, source ManagedLogSource) (ManagedOutputArchiveRead, error) {
	owner, binding, err := c.managedOutputArchiveOwner(ctx, request.Action)
	if err != nil {
		return ManagedOutputArchiveRead{}, &ManagedOutputArchiveError{Stage: ManagedOutputArchiveBinding, cause: err}
	}
	exact := *owner.Execution
	if source == nil {
		return ManagedOutputArchiveRead{}, &ManagedOutputArchiveError{Stage: ManagedOutputArchiveSource}
	}
	provider, err := source(ctx, managedOwnerCopy(owner))
	if err != nil || provider == nil {
		return ManagedOutputArchiveRead{}, &ManagedOutputArchiveError{Stage: ManagedOutputArchiveSource, cause: err}
	}
	content, err := provider.OpenOutputArchive(ctx, exact, request.Limits.MaxArchiveBytes)
	if err != nil {
		return ManagedOutputArchiveRead{}, &ManagedOutputArchiveError{Stage: ManagedOutputArchiveDownload, cause: err}
	}
	return ManagedOutputArchiveRead{Content: content, PublicationPrefix: binding.PublicationPrefix, MemoryDiagnosticsVersion: binding.MemoryDiagnosticsVersion}, nil
}
