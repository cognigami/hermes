package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// managedCollectionPage is private scheduling metadata, not result authority.
// Local positions address this exact retained page, never a fresh remote listing.
// The page-end opaque token cannot be installed until every pending entry succeeds.
type managedCollectionPage struct {
	StartCursor string
	EndCursor   string
	Pending     []kaggle.OutputEntry
	Next        int
	Complete    bool
}

func cloneManagedCollectionPage(page *managedCollectionPage) *managedCollectionPage {
	if page == nil {
		return nil
	}
	copy := *page
	copy.Pending = append([]kaggle.OutputEntry(nil), page.Pending...)
	for i := range copy.Pending {
		if copy.Pending[i].Size != nil {
			size := *copy.Pending[i].Size
			copy.Pending[i].Size = &size
		}
	}
	return &copy
}

func validateManagedCollectionPage(page *managedCollectionPage, cursor string) error {
	if page == nil {
		return nil
	}
	if len(page.StartCursor) > 4096 || page.StartCursor != cursor || len(page.Pending) == 0 || page.Next < 0 || page.Next >= len(page.Pending) {
		return fmt.Errorf("%w: invalid collection page continuation", ErrManagedInvalid)
	}
	if err := (kaggle.OutputPage{Entries: page.Pending, Cursor: page.EndCursor}).Validate(); err != nil {
		return fmt.Errorf("%w: invalid collection page continuation: %v", ErrManagedInvalid, err)
	}
	for _, entry := range page.Pending {
		kind, err := managedOutputKind(entry.Path)
		if err != nil || kind != "blob" && kind != "memory_diagnostic" && entry.Size != nil && *entry.Size > contracts.MaxMetadataBytes {
			return fmt.Errorf("%w: invalid collection page entry", ErrManagedInvalid)
		}
	}
	return nil
}

// This is an internal work quantum, not a transfer timeout or resource policy.
// Streams already opened always finish/close before a subsequent open can yield.
const managedCollectionOpenQuantum = 8

var errManagedCollectionYield = errors.New("managed collection open quantum exhausted")

type managedCollectionProvider struct {
	kaggle.Provider
	opens int
}

func (p *managedCollectionProvider) OpenOutput(ctx context.Context, ref kaggle.Ref, name string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.opens >= managedCollectionOpenQuantum {
		return nil, errManagedCollectionYield
	}
	p.opens++
	return p.Provider.OpenOutput(ctx, ref, name)
}

// Only these exact local control-flow shapes are yields. In particular a joined
// failure, even one containing this sentinel, retains its complete provenance.
func managedCollectionYield(err error) bool {
	if err == errManagedCollectionYield {
		return true
	}
	if scoped, ok := err.(*collectionFailure); ok {
		return managedCollectionYield(scoped.cause)
	}
	return false
}

// CPU collection can spend many opens within one candidate or final dependency
// chain. The fake-native path retains its historical whole-page semantics.
func (c *Controller) collectManagedCollectionPage(ctx context.Context, owner ManagedSession, provider kaggle.Provider, envelope contracts.FiniteBundleEnvelope, retained *managedCollectionPage) (progress ManagedCollectionProgress, result error) {
	progress.Cursor = owner.Cursor
	page := cloneManagedCollectionPage(retained)
	if err := validateManagedCollectionPage(page, owner.Cursor); err != nil {
		return progress, err
	}
	checkpoint := func() error {
		progress.pageSet = true
		progress.page = cloneManagedCollectionPage(page)
		metadata, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_, err := c.SaveManagedCollectionProgress(metadata, owner.ID, owner.OperationRevision, progress)
		return err
	}
	var pageErr error
	if page == nil {
		listed, err := provider.ListOutputs(ctx, *owner.Execution, owner.Cursor)
		pageErr = err
		if err := listed.Validate(); err != nil {
			return progress, errors.Join(pageErr, err)
		}
		if cleanCollection429(pageErr) {
			pageErr = &collectionFailure{operation: "listing", cause: pageErr}
		}
		progress.RetryAfter = max(listed.RetryAfter, managedCollectionRetryAfter(pageErr))
		if errors.Is(pageErr, kaggle.ErrCursorExpired) {
			progress.Cursor = ""
			return progress, errors.Join(pageErr, checkpoint())
		}
		if pageErr == nil {
			if err := c.clearCollectionBlock(ctx, owner, "", "", "listing"); err != nil {
				return progress, err
			}
		}
		if len(listed.Entries) == 0 {
			if pageErr != nil {
				return progress, pageErr
			}
			progress.Cursor = listed.Cursor
			progress.Complete = listed.Complete && owner.ExecutionTerminal
			if err := checkpoint(); err != nil {
				return ManagedCollectionProgress{Cursor: owner.Cursor, RetryAfter: progress.RetryAfter}, err
			}
			return progress, nil
		}
		page = cloneManagedCollectionPage(&managedCollectionPage{StartCursor: owner.Cursor, EndCursor: listed.Cursor, Pending: listed.Entries, Complete: listed.Complete && pageErr == nil})
		if err := checkpoint(); err != nil {
			return progress, errors.Join(pageErr, err)
		}
	}
	ack, err := c.FiniteAcknowledgment(ctx, owner.BundleDigest)
	if err != nil {
		return progress, errors.Join(pageErr, err)
	}
	metered := &managedCollectionProvider{Provider: provider}
	var entryErrors error
	// Attempt each initial pending entry at most once in this call. Failures
	// rotate behind unattempted siblings without granting page-end advancement.
	remaining := len(page.Pending)
	for remaining > 0 && len(page.Pending) > 0 {
		if err := ctx.Err(); err != nil {
			return progress, errors.Join(pageErr, entryErrors, err)
		}
		index := page.Next
		entry := page.Pending[index]
		opensBefore := metered.opens
		ack, err = c.collectManagedPageEntry(ctx, owner, metered, envelope, ack, entry)
		var optional *managedMemoryEntryError
		if errors.As(err, &optional) {
			// Retain independent failure/backoff provenance, but optional
			// diagnostics must not pin this page or block scientific siblings.
			entryErrors = errors.Join(entryErrors, err)
			progress.RetryAfter = max(progress.RetryAfter, managedCollectionRetryAfter(err))
			err = nil
		}
		if err != nil {
			page.Next = (index + 1) % len(page.Pending)
			if managedCollectionYield(err) {
				if metered.opens == opensBefore {
					// This entry was never attempted. Keep its opportunity;
					// rotating here can starve a tail behind a full failed quantum.
					page.Next = index
				}
				return progress, errors.Join(pageErr, entryErrors, checkpoint())
			}
			progress.RetryAfter = max(progress.RetryAfter, managedCollectionRetryAfter(err))
			entryErrors = errors.Join(entryErrors, err)
		} else {
			page.Pending = append(page.Pending[:index], page.Pending[index+1:]...)
			if len(page.Pending) == 0 {
				progress.Cursor = page.EndCursor
				progress.Complete = page.Complete && owner.ExecutionTerminal
				page = nil
			} else {
				page.Next = index % len(page.Pending)
			}
		}
		if err := checkpoint(); err != nil {
			// Only the checkpoint owns private continuation state; an aggregate
			// return must not install an uncommitted end token/completion bit.
			progress.Cursor = owner.Cursor
			progress.Complete = false
			return progress, errors.Join(pageErr, entryErrors, err)
		}
		remaining--
		if page == nil {
			break
		}
	}
	return progress, errors.Join(pageErr, entryErrors)
}

func (c *Controller) collectManagedPageEntry(ctx context.Context, owner ManagedSession, provider kaggle.Provider, envelope contracts.FiniteBundleEnvelope, ack contracts.FiniteImportAck, entry kaggle.OutputEntry) (contracts.FiniteImportAck, error) {
	kind, err := managedOutputKind(entry.Path)
	if err != nil {
		return ack, err
	}
	if kind != "blob" && kind != "memory_diagnostic" && entry.Size != nil && (*entry.Size < 0 || *entry.Size > contracts.MaxMetadataBytes) {
		return ack, fmt.Errorf("%w: provider metadata size bound", ErrManagedInvalid)
	}
	known, err := c.managedPageEntryAcknowledged(ctx, owner, envelope, ack, entry.Path, kind)
	if err != nil || known {
		return ack, err
	}
	switch kind {
	case "memory_diagnostic":
		err = c.collectManagedMemoryEntry(ctx, owner, provider, envelope, entry)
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
	return ack, err
}

// Suppression is entirely a local ACK decision, never a claim of fresh remote
// success or immutable remote contents. Only a genuine positive final suppresses
// a final path; an uncertainty/reconciliation-only ACK must allow later evidence.
func (c *Controller) managedPageEntryAcknowledged(ctx context.Context, owner ManagedSession, envelope contracts.FiniteBundleEnvelope, ack contracts.FiniteImportAck, name, kind string) (bool, error) {
	if kind != "candidate" && kind != "final" {
		return false, nil
	}
	digest := strings.TrimSuffix(path.Base(name), ".json")
	for _, member := range ack.Members {
		var original *contracts.FiniteMember
		for i := range envelope.Bundle.Members {
			if envelope.Bundle.Members[i].AssignmentDigest == member.AssignmentDigest {
				original = &envelope.Bundle.Members[i]
				break
			}
		}
		if original == nil {
			return false, fmt.Errorf("%w: acknowledged member outside managed bundle", ErrManagedInvalid)
		}
		assignment := original.Work.Assignment
		if kind == "final" {
			if digest == member.AssignmentDigest && member.FinalDigest != "" {
				return true, c.clearCollectionBlock(ctx, owner, assignment.AssignmentID, "", "final_metadata")
			}
			continue
		}
		for _, raw := range member.RawPublished {
			if raw != digest {
				continue
			}
			var unit string
			if err := c.db.QueryRowContext(ctx, "SELECT unit_id FROM candidates WHERE digest=? AND assignment_id=?", digest, assignment.AssignmentID).Scan(&unit); err != nil {
				return false, err
			}
			for _, bound := range assignment.Units {
				if bound.UnitID == unit {
					return true, c.clearCollectionBlock(ctx, owner, assignment.AssignmentID, unit, "")
				}
			}
			return false, fmt.Errorf("%w: acknowledged candidate outside original member", ErrManagedInvalid)
		}
	}
	if kind == "final" {
		for _, member := range envelope.Bundle.Members {
			if member.AssignmentDigest == digest {
				return false, nil
			}
		}
		return false, fmt.Errorf("%w: final outside original managed bundle", ErrManagedInvalid)
	}
	return false, nil
}
