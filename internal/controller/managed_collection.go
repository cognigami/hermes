package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// CollectManagedOutputs is the bounded collection callback for
// AdvanceManagedSession. Its caller owns the active operation/lifetime; payloads
// stream through ordinary bound ingress, never a second local collection store.
func (c *Controller) CollectManagedOutputs(ctx context.Context, owner ManagedSession, provider kaggle.Provider) (progress ManagedCollectionProgress, result error) {
	progress = ManagedCollectionProgress{Cursor: owner.Cursor}
	if !managedProviderPair(owner, provider) || owner.Execution == nil {
		return progress, fmt.Errorf("%w: exact managed execution required", ErrManagedInvalid)
	}
	if err := owner.Execution.Validate(); err != nil {
		return progress, err
	}
	current, err := c.ManagedSession(ctx, owner.ID)
	if err != nil {
		return progress, err
	}
	if owner.ActiveInstance != c.instance || current.ActiveInstance != c.instance || owner.OperationRevision != current.OperationRevision || owner.Phase != ManagedCollecting || current.Phase != ManagedCollecting || current.Execution == nil || *owner.Execution != *current.Execution || owner.BundleDigest != current.BundleDigest || owner.BundleID != current.BundleID || owner.Cursor != current.Cursor || owner.ExecutionTerminal != current.ExecutionTerminal {
		return progress, fmt.Errorf("%w: stale or foreign collection operation", ErrManagedInvalid)
	}
	if owner.ProviderKind == fixedCPUPlannedKind {
		defer func() { result = errors.Join(result, c.recordCollection429(ctx, owner, result)) }()
	}
	envelope, err := c.FiniteBundle(ctx, owner.BundleID)
	if err != nil {
		return progress, err
	}
	if owner.ProviderKind == fixedCPUPlannedKind && envelope.Bundle.KaggleCPU == nil {
		return progress, fmt.Errorf("%w: CPU owner lacks sealed profile", ErrManagedInvalid)
	}
	if envelope.BundleDigest != owner.BundleDigest {
		return progress, fmt.Errorf("%w: original bundle mismatch", ErrManagedInvalid)
	}
	if owner.ProviderKind == fixedCPUPlannedKind {
		return c.collectManagedCollectionPage(ctx, owner, provider, envelope, current.collectionPage)
	}
	page, pageErr := provider.ListOutputs(ctx, *owner.Execution, owner.Cursor)
	if err = page.Validate(); err != nil {
		return progress, errors.Join(pageErr, err)
	}
	if owner.ProviderKind == fixedCPUPlannedKind && cleanCollection429(pageErr) {
		pageErr = &collectionFailure{operation: "listing", cause: pageErr}
	}
	progress.RetryAfter = page.RetryAfter
	ack, err := c.FiniteAcknowledgment(ctx, owner.BundleDigest)
	if err != nil {
		return progress, errors.Join(pageErr, err)
	}
	if owner.ProviderKind == fixedCPUPlannedKind && pageErr == nil {
		if err = c.clearCollectionBlock(ctx, owner, "", "", "listing"); err != nil {
			return progress, err
		}
	}
	checkpoint := func(p ManagedCollectionProgress) error {
		metadata, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_, err := c.SaveManagedCollectionProgress(metadata, owner.ID, owner.OperationRevision, p)
		return err
	}
	if owner.ProviderKind == fixedCPUPlannedKind && errors.Is(pageErr, kaggle.ErrCursorExpired) {
		progress.Cursor = ""
		if err = checkpoint(progress); err != nil {
			return progress, errors.Join(pageErr, err)
		}
		return progress, pageErr
	}
	if pageErr != nil && len(page.Entries) == 0 {
		return progress, pageErr
	}
	var entryErrors error
	for _, entry := range page.Entries {
		if err = ctx.Err(); err != nil {
			return progress, errors.Join(pageErr, entryErrors, err)
		}
		kind, kindErr := managedOutputKind(entry.Path)
		if kindErr != nil {
			entryErrors = errors.Join(entryErrors, kindErr)
			continue
		}
		err = nil
		switch kind {
		case "memory_diagnostic":
			err = fmt.Errorf("%w: diagnostics require original fixed CPU source", ErrManagedInvalid)
		case "blob": // Candidate metadata supplies the original member/output credit.
		case "bundle":
			var claimed contracts.FiniteBundleEnvelope
			err = managedOutputMetadata(ctx, provider, *owner.Execution, entry, &claimed)
			if err == nil {
				err = claimed.Validate()
			}
			if err == nil && claimed.BundleDigest != envelope.BundleDigest {
				err = fmt.Errorf("%w: provider bundle changed", ErrManagedInvalid)
			}
		case "candidate":
			var report contracts.CandidateReport
			if err = managedOutputMetadata(ctx, provider, *owner.Execution, entry, &report); err == nil {
				ack, err = c.importManagedCandidate(ctx, owner, provider, envelope, ack, entry.Path, report)
			}
		case "final":
			var inventory contracts.FiniteFinalInventory
			err = managedOutputMetadata(ctx, provider, *owner.Execution, entry, &inventory)
			if cleanCollection429(err) {
				for _, member := range envelope.Bundle.Members {
					if path.Base(entry.Path) == member.AssignmentDigest+".json" {
						err = &collectionFailure{assignment: member.Work.Assignment.AssignmentID, operation: "final_metadata", cause: err}
						break
					}
				}
			}
			if err == nil {
				if inventory.BundleDigest != owner.BundleDigest || path.Base(entry.Path) != inventory.AssignmentDigest+".json" {
					err = fmt.Errorf("%w: final outside original managed bundle", ErrManagedInvalid)
				} else {
					ack, err = c.importManagedFinal(ctx, owner, provider, envelope, ack, inventory)
				}
			}
		}
		if err != nil {
			progress.RetryAfter = max(progress.RetryAfter, managedCollectionRetryAfter(err))
			entryErrors = errors.Join(entryErrors, err)
			continue
		}
		// Page cursors are opaque. Do not skip a later failing sibling by saving the
		// page's end cursor after just one good entry. Ordinary ACKs retain its work.
		if err = checkpoint(progress); err != nil {
			return progress, errors.Join(pageErr, entryErrors, err)
		}
	}
	if entryErrors != nil {
		return progress, errors.Join(pageErr, entryErrors)
	}
	progress.Cursor = page.Cursor
	progress.Complete = page.Complete && owner.ExecutionTerminal && pageErr == nil
	if err = checkpoint(progress); err != nil {
		return ManagedCollectionProgress{Cursor: owner.Cursor, RetryAfter: progress.RetryAfter}, errors.Join(pageErr, err)
	}
	return progress, pageErr
}

// Preserve every remote hint in a joined entry failure without changing its
// error classification or hiding an independent local/cleanup cause.
func managedCollectionRetryAfter(err error) time.Duration {
	var after time.Duration
	if remote, ok := err.(*kaggle.CPUHTTPError); ok {
		after = remote.RetryAfter
	}
	if many, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range many.Unwrap() {
			after = max(after, managedCollectionRetryAfter(child))
		}
	} else if one, ok := err.(interface{ Unwrap() error }); ok {
		after = max(after, managedCollectionRetryAfter(one.Unwrap()))
	}
	return after
}

func (c *Controller) importManagedFinal(ctx context.Context, owner ManagedSession, provider kaggle.Provider, envelope contracts.FiniteBundleEnvelope, ack contracts.FiniteImportAck, inventory contracts.FiniteFinalInventory) (contracts.FiniteImportAck, error) {
	var original *contracts.FiniteMember
	for i := range envelope.Bundle.Members {
		m := &envelope.Bundle.Members[i]
		if m.AssignmentDigest == inventory.AssignmentDigest {
			original = m
			break
		}
	}
	if original == nil {
		return ack, fmt.Errorf("%w: unknown final member", ErrManagedInvalid)
	}
	if err := inventory.ValidateForAssignment(*original.Work.Assignment); err != nil {
		return ack, err
	}
	// Listing order is not dependency order. A genuine positive final names its
	// raw candidates, so fetch only missing declared records by their exact digest.
	// Uncertainty alone must not wait for raw files that might never be available.
	if inventory.Final != nil && !inventory.Uncertain {
		for _, digest := range inventory.Reconciliation.CandidateDigests {
			known := false
			for _, m := range ack.Members {
				if m.AssignmentDigest == original.AssignmentDigest {
					for _, raw := range m.RawPublished {
						if raw == digest {
							known = true
						}
					}
				}
			}
			if known {
				continue
			}
			name := "candidates/" + digest + ".json"
			var report contracts.CandidateReport
			if err := managedReadMetadata(ctx, provider, *owner.Execution, name, nil, &report); err != nil {
				return ack, &collectionFailure{assignment: original.Work.Assignment.AssignmentID, operation: "final_metadata", cause: err}
			}
			if report.AssignmentID != original.Work.Assignment.AssignmentID {
				return ack, fmt.Errorf("%w: final candidate member changed", ErrManagedInvalid)
			}
			var err error
			ack, err = c.importManagedCandidate(ctx, owner, provider, envelope, ack, name, report)
			if err != nil {
				return ack, err
			}
		}
	}
	if _, err := c.ImportFiniteFinal(ctx, inventory); err != nil {
		return ack, err
	}
	if owner.ProviderKind == fixedCPUPlannedKind {
		if err := c.clearCollectionBlock(ctx, owner, original.Work.Assignment.AssignmentID, "", "final_metadata"); err != nil {
			return ack, err
		}
	}
	return c.FiniteAcknowledgment(ctx, owner.BundleDigest)
}

func managedOutputKind(name string) (string, error) {
	if !contracts.ValidPath(name) {
		return "", fmt.Errorf("%w: unconfined provider output", ErrManagedInvalid)
	}
	if name == "bundle.json" {
		return "bundle", nil
	}
	if name == contracts.MemoryDiagnosticsPath {
		return "memory_diagnostic", nil
	}
	prefix, base, ok := strings.Cut(name, "/")
	if ok && !strings.Contains(base, "/") {
		if prefix == "blobs" && ingressDigest(base) {
			return "blob", nil
		}
		if (prefix == "candidates" || prefix == "finals") && strings.HasSuffix(base, ".json") && ingressDigest(strings.TrimSuffix(base, ".json")) {
			if prefix == "candidates" {
				return "candidate", nil
			}
			return "final", nil
		}
	}
	return "", fmt.Errorf("%w: undeclared provider output path", ErrManagedInvalid)
}
func managedOutputMetadata(ctx context.Context, provider kaggle.Provider, ref kaggle.Ref, entry kaggle.OutputEntry, dst any) error {
	return managedReadMetadata(ctx, provider, ref, entry.Path, entry.Size, dst)
}
func managedReadMetadata(ctx context.Context, provider kaggle.Provider, ref kaggle.Ref, name string, size *int64, dst any) (result error) {
	if size != nil && (*size < 0 || *size > contracts.MaxMetadataBytes) {
		return fmt.Errorf("%w: provider metadata size bound", ErrManagedInvalid)
	}
	source, err := provider.OpenOutput(ctx, ref, name)
	if err != nil {
		return err
	}
	if source == nil {
		return fmt.Errorf("%w: missing provider stream", ErrManagedInvalid)
	}
	closed := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { defer close(closed); source.Close() })
	defer func() {
		if !stop() {
			<-closed
		}
		result = errors.Join(result, source.Close())
	}()
	b, err := io.ReadAll(io.LimitReader(source, contracts.MaxMetadataBytes+1))
	if err != nil {
		return err
	}
	if len(b) > contracts.MaxMetadataBytes || (size != nil && int64(len(b)) != *size) {
		return fmt.Errorf("%w: provider metadata truncated/oversized", ErrManagedInvalid)
	}
	err = contracts.Decode(bytes.NewReader(b), dst)
	if provider.Kind() == kaggle.CPUHTTPProtocol {
		// Only this known remote-response boundary can classify a truncated
		// representation; local/fake decode errors retain their original policy.
		return kaggle.CPUOutputMetadataError(err)
	}
	return err
}
func (c *Controller) importManagedCandidate(ctx context.Context, owner ManagedSession, provider kaggle.Provider, envelope contracts.FiniteBundleEnvelope, ack contracts.FiniteImportAck, name string, report contracts.CandidateReport) (contracts.FiniteImportAck, error) {
	digest, err := contracts.Digest(report.Candidate)
	if err != nil {
		return ack, err
	}
	if path.Base(name) != digest+".json" {
		return ack, fmt.Errorf("%w: candidate path/digest mismatch", ErrManagedInvalid)
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return ack, err
	}
	_, err = c.finiteCandidateScope(tx, owner.BundleDigest, report)
	tx.Rollback()
	if err != nil {
		return ack, err
	}
	memberDigest := ""
	var originalInputs []contracts.Artifact
	for _, member := range envelope.Bundle.Members {
		if member.Work.Assignment.AssignmentID == report.AssignmentID {
			memberDigest = member.AssignmentDigest
			for _, unit := range member.Work.Units {
				if unit.UnitID == report.Candidate.UnitID && unit.SpecDigest == report.Candidate.SpecDigest {
					originalInputs = unit.Inputs
					break
				}
			}
			break
		}
	}
	if memberDigest == "" {
		return ack, fmt.Errorf("%w: unknown managed member", ErrManagedInvalid)
	}
	published := false
	for _, member := range ack.Members {
		if member.AssignmentDigest == memberDigest {
			for _, raw := range member.RawPublished {
				if raw == digest {
					published = true
				}
			}
		}
	}
	if !published {
		for _, file := range report.Candidate.Files {
			// A prior partial collection may have durably published this blob
			// before another file failed or the candidate ACK committed. Reuse
			// only verified catalog bytes already linked to this original member;
			// an unreferenced on-disk file alone grants no publication authority.
			var catalogSize, outputSize int64
			err := c.db.QueryRowContext(ctx, `SELECT a.size,o.size FROM artifacts a JOIN assignment_output_blobs o ON o.digest=a.digest WHERE a.digest=? AND o.assignment_id=?`, file.Artifact.Digest, report.AssignmentID).Scan(&catalogSize, &outputSize)
			if err == nil {
				if catalogSize != file.Artifact.Size || outputSize != file.Artifact.Size {
					return ack, fmt.Errorf("%w: retained candidate artifact size mismatch", ErrManagedInvalid)
				}
				if err = c.store.Contains(file.Artifact.Digest, file.Artifact.Size); err != nil {
					return ack, err
				}
				continue
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return ack, err
			}
			// Candidates may retain their original unit inputs. These exact sealed
			// bytes are already approved locally, but still pass ordinary finite
			// ingress to establish this member's output link and accounting.
			originalInput := false
			for _, input := range originalInputs {
				if input.Digest == file.Artifact.Digest {
					if input.Size != file.Artifact.Size {
						return ack, fmt.Errorf("%w: original input artifact size mismatch", ErrManagedInvalid)
					}
					originalInput = true
					break
				}
			}
			var source io.ReadCloser
			if originalInput {
				if err = c.db.QueryRowContext(ctx, "SELECT size FROM artifacts WHERE digest=?", file.Artifact.Digest).Scan(&catalogSize); err != nil {
					return ack, err
				}
				if catalogSize != file.Artifact.Size {
					return ack, fmt.Errorf("%w: original input catalog size mismatch", ErrManagedInvalid)
				}
				if err = c.store.Contains(file.Artifact.Digest, file.Artifact.Size); err != nil {
					return ack, err
				}
				source, err = c.store.Open(file.Artifact.Digest)
				if err != nil {
					return ack, err
				}
			} else {
				source, err = provider.OpenOutput(ctx, *owner.Execution, "blobs/"+file.Artifact.Digest)
				if err != nil {
					return ack, &collectionFailure{assignment: report.AssignmentID, unit: report.Candidate.UnitID, operation: "blob", cause: err}
				}
			}
			if source == nil {
				return ack, fmt.Errorf("%w: missing artifact stream", ErrManagedInvalid)
			}
			err = c.PublishFiniteArtifact(ctx, owner.BundleDigest, memberDigest, report.AssignmentID, file.Artifact.Digest, file.Artifact.Size, source)
			closeErr := source.Close()
			if err = errors.Join(err, closeErr); err != nil {
				return ack, err
			}
		}
	}
	if _, err = c.ImportFiniteCandidate(ctx, owner.BundleDigest, report); err != nil {
		return ack, err
	}
	if owner.ProviderKind == fixedCPUPlannedKind {
		if err = c.clearCollectionBlock(ctx, owner, report.AssignmentID, report.Candidate.UnitID, ""); err != nil {
			return ack, err
		}
	}
	// A request replay can return a historical subset; always reload current ACK.
	return c.FiniteAcknowledgment(ctx, owner.BundleDigest)
}
