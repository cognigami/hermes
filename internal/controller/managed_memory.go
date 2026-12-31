package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

const managedMemorySchema = `CREATE TABLE IF NOT EXISTS managed_memory_diagnostics(
 owner_id TEXT PRIMARY KEY REFERENCES managed_sessions(id),
 source_digest TEXT NOT NULL, execution BLOB NOT NULL,
 document BLOB NOT NULL CHECK(length(document)<=65536));`

// Original source authority is shared by optional diagnostics and archive reads.
// Neither today's bootstrap configuration nor a provider-supplied path/version
// can enable a namespace for an already issued owner.
func (c *Controller) managedCPUOriginalSourceBinding(ctx context.Context, owner ManagedSession) (kaggle.CPUSourceBinding, error) {
	var empty kaggle.CPUSourceBinding
	if owner.ProviderKind != fixedCPUPlannedKind || owner.PreparedSource == nil || owner.Input == nil {
		return empty, ErrManagedInvalid
	}
	plan, err := c.managedPlan(ctx, owner)
	if err != nil {
		return empty, err
	}
	source, err := c.loadManagedCPUSource(ctx, *owner.PreparedSource)
	if err != nil {
		return empty, err
	}
	profile, err := contracts.Digest(plan.Bundle.Bundle.KaggleCPU.Profile)
	if err != nil {
		return empty, err
	}
	input := kaggle.ProvisionedCPUInput{Ref: *owner.Input, BundleDigest: owner.BundleDigest, ProfileDigest: profile, Inventory: plan.Bundle.Bundle.Blobs}
	binding, err := kaggle.CPUInputBinding(plan, input, owner.SubmissionKey)
	if err != nil {
		return empty, err
	}
	binding.PublicationPrefix = source.Binding.PublicationPrefix
	binding.MemoryDiagnosticsVersion = source.Binding.MemoryDiagnosticsVersion
	if binding != source.Binding || binding.MemoryDiagnosticsVersion != 0 && binding.MemoryDiagnosticsVersion != contracts.MemoryDiagnosticsVersion {
		return empty, ErrManagedInvalid
	}
	return binding, nil
}

// This read-only opt-in view is cached operational evidence, not a fresh provider
// query, final snapshot guarantee, member OOM diagnosis or enforcement proof.
// Terminal identity and prepared-source identity are attached by the controller.
type ManagedMemoryStatus struct {
	SchemaVersion        int                          `json:"schema_version"`
	Terminal             ManagedTerminalStatus        `json:"terminal"`
	Status               string                       `json:"status"`
	PreparedSourceDigest string                       `json:"prepared_source_digest,omitempty"`
	Document             *contracts.MemoryDiagnostics `json:"document,omitempty"`
}

func (s ManagedMemoryStatus) Validate(ownerID string) error {
	if s.SchemaVersion != contracts.Version || s.Terminal.Validate(ownerID) != nil || s.PreparedSourceDigest != "" && !ingressDigest(s.PreparedSourceDigest) {
		return fmt.Errorf("%w: memory diagnostic identity", ErrManagedInvalid)
	}
	switch s.Status {
	case "unsupported", "not_prepared", "disabled", "not_collected":
		if s.Document != nil {
			return fmt.Errorf("%w: unexpected memory document", ErrManagedInvalid)
		}
	case "recorded":
		if s.Document == nil || s.Document.Validate() != nil || s.Document.OwnerID != ownerID || s.PreparedSourceDigest == "" || s.Terminal.Execution == nil {
			return fmt.Errorf("%w: unbound memory document", ErrManagedInvalid)
		}
	default:
		return fmt.Errorf("%w: memory diagnostic status", ErrManagedInvalid)
	}
	return nil
}

// ManagedMemoryStatusStage distinguishes the original owner lookup from its
// memory projection: a missing projection dependency is not a missing owner.
type ManagedMemoryStatusStage uint8

const (
	ManagedMemoryOwnerLoad ManagedMemoryStatusStage = iota + 1
	ManagedMemoryProjection
)

// ManagedMemoryStatusError preserves failure origin and cause without exposing
// private metadata in its message. Transports must classify the stage before
// using the cause to distinguish a missing owner.
type ManagedMemoryStatusError struct {
	Stage ManagedMemoryStatusStage
	cause error
}

func (e *ManagedMemoryStatusError) Error() string {
	if e.Stage == ManagedMemoryProjection {
		return "managed memory metadata unavailable"
	}
	return "managed session metadata unavailable"
}

func (e *ManagedMemoryStatusError) Unwrap() error { return e.cause }

func (c *Controller) ManagedMemoryStatus(ctx context.Context, ownerID string) (ManagedMemoryStatus, error) {
	owner, err := c.ManagedSession(ctx, ownerID)
	if err != nil {
		return ManagedMemoryStatus{}, &ManagedMemoryStatusError{Stage: ManagedMemoryOwnerLoad, cause: err}
	}
	status, err := c.managedMemoryProjection(ctx, owner)
	if err != nil {
		return ManagedMemoryStatus{}, &ManagedMemoryStatusError{Stage: ManagedMemoryProjection, cause: err}
	}
	return status, nil
}

func (c *Controller) managedMemoryProjection(ctx context.Context, owner ManagedSession) (ManagedMemoryStatus, error) {
	ownerID := owner.ID
	result := ManagedMemoryStatus{SchemaVersion: contracts.Version, Terminal: managedTerminalProjection(owner), Status: "unsupported"}
	if owner.ProviderKind != fixedCPUPlannedKind {
		return result, nil
	}
	result.Status = "not_prepared"
	if owner.PreparedSource == nil || owner.Input == nil {
		return result, nil
	}
	result.PreparedSourceDigest = owner.PreparedSource.Digest
	binding, err := c.managedCPUOriginalSourceBinding(ctx, owner)
	if err != nil {
		return ManagedMemoryStatus{}, err
	}
	result.Status = "disabled"
	if binding.MemoryDiagnosticsVersion == 0 {
		return result, nil
	}
	result.Status = "not_collected"
	var source string
	var execution, body []byte
	err = c.db.QueryRowContext(ctx, "SELECT source_digest,execution,CASE WHEN length(document)<=65536 THEN document END FROM managed_memory_diagnostics WHERE owner_id=?", ownerID).Scan(&source, &execution, &body)
	if errors.Is(err, sql.ErrNoRows) {
		return result, nil
	}
	if err != nil {
		return ManagedMemoryStatus{}, err
	}
	var document contracts.MemoryDiagnostics
	if source != result.PreparedSourceDigest || owner.Execution == nil || !bytes.Equal(execution, encoded(*owner.Execution)) || len(body) == 0 || contracts.Decode(bytes.NewReader(body), &document) != nil {
		return ManagedMemoryStatus{}, ErrManagedInvalid
	}
	envelope, err := c.FiniteBundle(ctx, owner.BundleID)
	if err != nil {
		return ManagedMemoryStatus{}, err
	}
	if document.ValidateForEnvelope(envelope) != nil {
		return ManagedMemoryStatus{}, ErrManagedInvalid
	}
	result.Status, result.Document = "recorded", &document
	return result, result.Validate(ownerID)
}

// Failed optional reads are removed from this saved page while retaining real
// transport/Close/cancellation/store provenance in the aggregate. They are NOT
// collectionFailure facts and can never establish inaccessible scientific data.
type managedMemoryEntryError struct{ cause error }

func (e *managedMemoryEntryError) Error() string { return "optional memory diagnostic unavailable" }
func (e *managedMemoryEntryError) Unwrap() error { return e.cause }

var errMemoryDiagnosticLocal = errors.New("memory diagnostic independent local failure")

type memoryDiagnosticLocalError struct{ cause error }

func (e *memoryDiagnosticLocalError) Error() string {
	return "memory diagnostic local operation failed"
}
func (e *memoryDiagnosticLocalError) Unwrap() []error {
	return []error{e.cause, errMemoryDiagnosticLocal}
}
func memoryDiagnosticLocal(err error) error {
	if err == nil {
		return nil
	}
	return &memoryDiagnosticLocalError{cause: err}
}

func (c *Controller) collectManagedMemoryEntry(ctx context.Context, owner ManagedSession, provider kaggle.Provider, envelope contracts.FiniteBundleEnvelope, entry kaggle.OutputEntry) error {
	binding, err := c.managedCPUOriginalSourceBinding(ctx, owner)
	if err != nil {
		return err
	}
	if binding.MemoryDiagnosticsVersion != contracts.MemoryDiagnosticsVersion {
		return fmt.Errorf("%w: diagnostic namespace not enabled for original source", ErrManagedInvalid)
	}
	// Oversized/invalid optional contents do not block scientific collection.
	if entry.Size != nil && (*entry.Size < 0 || *entry.Size > contracts.MaxMemoryDiagnosticsBytes) {
		return nil
	}
	source, err := provider.OpenOutput(ctx, *owner.Execution, entry.Path)
	if kaggle.IsCleanCPUDiagnosticSizeError(err) {
		return nil
	}
	if managedCollectionYield(err) {
		return err
	}
	optional := func(err error) error {
		if err == nil {
			return nil
		}
		return &managedMemoryEntryError{cause: err}
	}
	if err != nil {
		return optional(err)
	}
	if source == nil {
		return optional(errors.New("memory diagnostic stream missing"))
	}
	closed := make(chan struct{})
	var closeErr error
	stop := context.AfterFunc(ctx, func() { defer close(closed); closeErr = source.Close() })
	body, readErr := io.ReadAll(io.LimitReader(source, contracts.MaxMemoryDiagnosticsBytes+1))
	if !stop() {
		<-closed
	} else {
		closeErr = source.Close()
	}
	closeErr = memoryDiagnosticLocal(closeErr)
	if kaggle.IsCleanCPUDiagnosticSizeError(errors.Join(readErr, closeErr, ctx.Err())) {
		return nil
	}
	var remoteRead *kaggle.CPUResponseReadError
	if readErr != nil && ctx.Err() == nil && !errors.As(readErr, &remoteRead) {
		readErr = memoryDiagnosticLocal(readErr)
	}
	if err = errors.Join(readErr, closeErr, ctx.Err()); err != nil {
		return optional(err)
	}
	if len(body) > contracts.MaxMemoryDiagnosticsBytes || entry.Size != nil && int64(len(body)) != *entry.Size {
		return nil
	}
	_, err = c.saveManagedMemoryDiagnostics(ctx, owner, envelope, body)
	if err != nil && ctx.Err() == nil {
		err = memoryDiagnosticLocal(err)
	}
	return optional(err)
}

func memoryDiagnosticsPreservePeaks(before, after contracts.MemoryDiagnostics) bool {
	current := make(map[string]contracts.MemoryMemberDiagnostics, len(after.Members))
	for _, member := range after.Members {
		current[member.AssignmentDigest] = member
	}
	for _, old := range before.Members {
		if old.LifetimePeak.State != "known" && old.SampledPeak == nil {
			continue
		}
		next, ok := current[old.AssignmentDigest]
		if !ok || old.PID != next.PID || old.StartTicks != next.StartTicks {
			return false
		}
		if old.LifetimePeak.State == "known" && (next.LifetimePeak.State != "known" || *next.LifetimePeak.Bytes < *old.LifetimePeak.Bytes) {
			return false
		}
		if old.SampledPeak != nil && (next.SampledPeak == nil || *next.SampledPeak.RSS.Bytes < *old.SampledPeak.RSS.Bytes) {
			return false
		}
	}
	return true
}

// No request IDs or scientific ACKs are created. Sequence replays are exact;
// malformed/conflicting/regressing optional documents leave the good prefix.
func (c *Controller) saveManagedMemoryDiagnostics(ctx context.Context, owner ManagedSession, envelope contracts.FiniteBundleEnvelope, body []byte) (bool, error) {
	var document contracts.MemoryDiagnostics
	if len(body) == 0 || len(body) > contracts.MaxMemoryDiagnosticsBytes || contracts.Decode(bytes.NewReader(body), &document) != nil || document.ValidateForEnvelope(envelope) != nil {
		return false, nil
	}
	binding, err := c.managedCPUOriginalSourceBinding(ctx, owner)
	if err != nil {
		return false, err
	}
	if binding.MemoryDiagnosticsVersion != contracts.MemoryDiagnosticsVersion {
		return false, ErrManagedInvalid
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if err = collectionFactFence(tx, c, owner); err != nil {
		return false, err
	}
	current, err := managedLoad(tx, owner.ID)
	if err != nil {
		return false, err
	}
	if current.PreparedSource == nil || owner.PreparedSource == nil || *current.PreparedSource != *owner.PreparedSource || current.BundleID != envelope.Bundle.BundleID || current.BundleDigest != envelope.BundleDigest {
		return false, ErrManagedInvalid
	}
	var oldSource string
	var oldExecution, oldBody []byte
	err = tx.QueryRow("SELECT source_digest,execution,CASE WHEN length(document)<=65536 THEN document END FROM managed_memory_diagnostics WHERE owner_id=?", owner.ID).Scan(&oldSource, &oldExecution, &oldBody)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if err == nil {
		var old contracts.MemoryDiagnostics
		if oldSource != owner.PreparedSource.Digest || !bytes.Equal(oldExecution, encoded(*owner.Execution)) || len(oldBody) == 0 || contracts.Decode(bytes.NewReader(oldBody), &old) != nil || old.ValidateForEnvelope(envelope) != nil {
			return false, ErrManagedInvalid
		}
		if document.Sequence <= old.Sequence {
			return document.Sequence == old.Sequence && bytes.Equal(body, oldBody), nil
		}
		if !memoryDiagnosticsPreservePeaks(old, document) {
			return false, nil
		}
	}
	_, err = tx.Exec("INSERT INTO managed_memory_diagnostics(owner_id,source_digest,execution,document) VALUES(?,?,?,?) ON CONFLICT(owner_id) DO UPDATE SET source_digest=excluded.source_digest,execution=excluded.execution,document=excluded.document", owner.ID, owner.PreparedSource.Digest, encoded(*owner.Execution), body)
	if err != nil {
		return false, err
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
