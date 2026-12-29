package controller

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hermes/internal/controller/kaggle"
	"log"
	"strings"
	"time"
)

func (c *Controller) managedClaim(ctx context.Context) (ManagedSession, string, error) {
	return c.managedClaimKind(ctx, "fake-native-darwin")
}
func (c *Controller) managedClaimKind(ctx context.Context, kind string) (ManagedSession, string, error) {
	return c.managedClaimOwner(ctx, kind, "")
}
func (c *Controller) managedClaimOwner(ctx context.Context, kind, wanted string) (ManagedSession, string, error) {
	c.managedMu.Lock()
	defer c.managedMu.Unlock()
	if c.managedClosed {
		if err := c.recoverManagedClaimOnly(ctx, kind, wanted); err != nil {
			return ManagedSession{}, "", err
		}
		return ManagedSession{}, "", ErrManagedUnavailable
	}
	return c.claimManagedOwner(ctx, kind, wanted)
}

// Caller owns either a whole managed-action admission or the admission mutex.
func (c *Controller) claimManagedOwner(ctx context.Context, kind, wanted string) (ManagedSession, string, error) {
	var empty ManagedSession
	claimContext := ctx
	if kind == fixedCPUPlannedKind && wanted != "" {
		// Selected service steps already hold the authority WG. Finish this
		// bounded metadata-only admission before honoring cancellation in
		// plan/provider IO, instead of racing SQL's automatic rollback.
		claimContext = context.WithoutCancel(ctx)
	}
	tx, e := c.db.BeginTx(claimContext, nil)
	if e != nil {
		return empty, "", e
	}
	defer tx.Rollback()
	if err := c.recoverOldManagedClaim(tx, kind, wanted); err != nil {
		return empty, "", err
	}
	filter := ""
	args := []any{kind}
	if wanted != "" {
		filter = " AND id=?"
		args = append(args, wanted)
	}
	var id string
	e = tx.QueryRow("SELECT id FROM managed_sessions INDEXED BY managed_kind_due WHERE provider_kind=?"+filter+" AND active_instance='' AND phase!='closed' AND (phase!='unresolved' OR ("+redundantCPURecoverySQL+")) AND next_due<=? ORDER BY next_due,id LIMIT 1", append(args, time.Now().UnixMilli())...).Scan(&id)
	if errors.Is(e, sql.ErrNoRows) {
		return empty, "", ErrManagedUnavailable
	}
	if e != nil {
		return empty, "", e
	}
	owner, e := managedLoad(tx, id)
	if e != nil {
		return empty, "", e
	}
	action := ""
	switch owner.Phase {
	case ManagedSealed, ManagedStaging:
		action = "stage"
		owner.Phase = ManagedStaging
	case ManagedStaged:
		action = "submit"
		if kind == kaggle.FakeNativeDarwin {
			owner.Phase = ManagedSubmitting
		}
	case ManagedSubmitting:
		action = "resolve"
	case ManagedRunning:
		action = "observe"
	case ManagedCollecting:
		action = "collect"
	case ManagedUnresolved:
		if kind != fixedCPUPlannedKind || owner.Execution == nil || owner.Input == nil || owner.PreparedSource == nil {
			return empty, "", ErrManagedInvalid
		}
		accepted, err := notebookAllAccepted(tx, owner)
		if err != nil {
			return empty, "", err
		}
		if !accepted {
			return empty, "", ErrManagedInvalid
		}
		action = "observe-redundant"
	default:
		return empty, "", fmt.Errorf("%w: unexpected phase", ErrManagedInvalid)
	}
	if cpuBeforeSubmitIntent(owner) {
		_, expired, err := cpuUnsubmittedExpiryPlan(tx, owner)
		if err != nil {
			return empty, "", err
		}
		if expired {
			action = "retire-unsubmitted"
		}
	}
	if kind == fixedCPUPlannedKind && owner.ExecutionTerminal {
		accepted, err := notebookAllAccepted(tx, owner)
		if err != nil {
			return empty, "", err
		}
		if accepted {
			action = "settle"
		}
	}
	owner.ActiveInstance = c.instance
	owner.OperationRevision++
	if e = managedSave(tx, owner); e != nil {
		return empty, "", e
	}
	return owner, action, tx.Commit()
}
func (c *Controller) managedFinish(ctx context.Context, claimed ManagedSession, change func(*ManagedSession) error, operationError error) (ManagedSession, error) {
	var apply func(*sql.Tx, *ManagedSession) error
	if change != nil {
		apply = func(_ *sql.Tx, current *ManagedSession) error { return change(current) }
	}
	return c.managedFinishTx(ctx, claimed, apply, operationError, false)
}

// Unlike a rejected metadata-only proposal, no-execution reconciliation changes
// ordinary reservations as well as the managed owner. Any callback failure must
// roll back the entire existing finish transaction, never commit a partial refund.
func (c *Controller) managedFinishAtomic(ctx context.Context, claimed ManagedSession, change func(*sql.Tx, *ManagedSession) error, operationError error) (ManagedSession, error) {
	return c.managedFinishTx(ctx, claimed, change, operationError, true)
}

func (c *Controller) managedFinishTx(ctx context.Context, claimed ManagedSession, change func(*sql.Tx, *ManagedSession) error, operationError error, rollbackChange bool) (result ManagedSession, resultErr error) {
	finishCommitted := false
	var putFailure *kaggle.CPUInputPUTError
	if errors.As(operationError, &putFailure) {
		putExpected := managedCPUExpectedCause(operationError)
		// Attribute only the original claim, never a provider proposal. Invalid
		// metadata must not turn this bounded diagnostic into a text/URL sink.
		ownerID := "invalid"
		if digest, ok := strings.CutPrefix(claimed.ID, "managed-"); ok && ingressDigest(digest) {
			ownerID = claimed.ID
		}
		// Registered before transaction cleanup so this observes its final
		// result. False means commit was NOT confirmed, not rollback/no-effect.
		defer func() {
			log.Printf("operation=input_upload_put_finish owner_id=%s operation_revision=%d do_error=%t eof_qualified=%t source_error=%t file_close_error=%t response_close_error=%t put_expected_cause=%t finish_committed=%t expected_cause=%t service_pending=%t canceled=%t context_canceled=%t",
				ownerID, claimed.OperationRevision, putFailure.DoError, putFailure.EOFQualified,
				putFailure.SourceError, putFailure.FileCloseError, putFailure.ResponseCloseError,
				putExpected, finishCommitted, managedCPUExpectedCause(resultErr), managedCPUCommittedPending(resultErr),
				errors.Is(resultErr, context.Canceled), ctx.Err() == context.Canceled)
		}()
	}
	// Caller retains the existing lifetime WG until this short metadata commit
	// ends. Cancellation cannot erase an ambiguous external side effect.
	tx, e := c.db.BeginTx(context.WithoutCancel(ctx), nil)
	if e != nil {
		return claimed, errors.Join(operationError, e)
	}
	defer tx.Rollback()
	owner, e := managedLoad(tx, claimed.ID)
	if e != nil {
		return claimed, errors.Join(operationError, e)
	}
	if owner.ActiveInstance != c.instance || owner.OperationRevision != claimed.OperationRevision {
		return owner, errors.Join(operationError, fmt.Errorf("%w: stale operation", ErrManagedInvalid))
	}
	rejected := false
	if change != nil {
		proposed := managedOwnerCopy(owner)
		if e = change(tx, &proposed); e != nil {
			if rollbackChange {
				return owner, errors.Join(operationError, e)
			}
			rejected = true
			operationError = errors.Join(operationError, e)
		} else {
			owner = proposed
		}
	}
	if !rejected {
		if cpuBeforeSubmitIntent(owner) {
			plan, expired, err := cpuUnsubmittedExpiryPlan(tx, owner)
			if err != nil {
				return owner, errors.Join(operationError, err)
			}
			if expired {
				if err = c.retireCPUUnsubmittedExpiry(tx, &owner, plan); err != nil {
					return owner, errors.Join(operationError, err)
				}
			}
		}
		if _, e = c.settleRedundantCPUAccepted(tx, &owner); e != nil {
			return owner, errors.Join(operationError, e)
		}
	}
	owner.ActiveInstance = ""
	owner.LastError = ""
	if operationError != nil {
		owner.LastError = operationError.Error()
		if len(owner.LastError) > 1024 {
			owner.LastError = owner.LastError[:1024]
		}
	}
	// Atomic no-execution closure carries an original absolute cooldown. A
	// callback that outlives it must not silently renew that already elapsed bound.
	if !(rollbackChange && owner.Phase == ManagedClosed) && !owner.NextDue.After(time.Now()) {
		owner.NextDue = managedRetry(0)
	}
	if e = managedSave(tx, owner); e != nil {
		return owner, errors.Join(operationError, e)
	}
	if e = tx.Commit(); e != nil {
		return owner, errors.Join(operationError, e)
	}
	finishCommitted = true
	if operationError != nil && !rejected && managedCPUExpectedCause(operationError) {
		return owner, &managedOperationError{cause: operationError}
	}
	return owner, operationError
}
func (c *Controller) managedPlan(ctx context.Context, owner ManagedSession) (kaggle.StagePlan, error) {
	envelope, e := c.FiniteBundle(ctx, owner.BundleID)
	if e != nil {
		return kaggle.StagePlan{}, e
	}
	if envelope.BundleDigest != owner.BundleDigest {
		return kaggle.StagePlan{}, fmt.Errorf("%w: immutable bundle mismatch", ErrManagedInvalid)
	}
	plan := kaggle.StagePlan{Key: owner.StageKey, Bundle: envelope, WorkersPerSession: owner.WorkersPerSession}
	if owner.ProviderKind == fixedCPUPlannedKind {
		return plan, kaggle.ValidateCPUStagePlan(plan)
	}
	return plan, plan.Validate()
}

// AdvanceManagedSession performs ONE due owner's bounded operation. It starts
// no runner/scheduler loop. A collection callback uses ordinary ingress/import
// and SaveManagedCollectionProgress; no provider writes private storage directly.
// Operational errors return alongside the durably retained owner, so callers can
// service unrelated due owners rather than treating pending collection as exit.
func (c *Controller) AdvanceManagedSession(ctx context.Context, provider kaggle.Provider, collect ManagedCollectionFunc) (ManagedSession, error) {
	if provider == nil || provider.Kind() != kaggle.FakeNativeDarwin {
		return ManagedSession{}, fmt.Errorf("%w: only local fake native-Darwin provider admitted", ErrManagedInvalid)
	}
	return c.advanceManagedWithProvider(ctx, kaggle.FakeNativeDarwin, func(context.Context, ManagedSession, kaggle.StagePlan) (kaggle.Provider, error) { return provider, nil }, collect)
}
func (c *Controller) advanceManagedWithProvider(ctx context.Context, kind string, setup func(context.Context, ManagedSession, kaggle.StagePlan) (kaggle.Provider, error), collect ManagedCollectionFunc) (ManagedSession, error) {
	return c.advanceManagedOwnerWithProvider(ctx, kind, "", setup, collect)
}
func (c *Controller) advanceManagedOwnerWithProvider(ctx context.Context, kind, wanted string, setup func(context.Context, ManagedSession, kaggle.StagePlan) (kaggle.Provider, error), collect ManagedCollectionFunc) (ManagedSession, error) {
	return c.advanceManagedOwnerWithClaimOutcome(ctx, kind, wanted, setup, collect, nil)
}

// Only the standing dispatcher opts into this synchronous, pre-work outcome.
// Legacy callers retain their exact owner/error results. No flag is persisted.
func (c *Controller) advanceManagedOwnerWithClaimOutcome(ctx context.Context, kind, wanted string, setup func(context.Context, ManagedSession, kaggle.StagePlan) (kaggle.Provider, error), collect ManagedCollectionFunc, selectedClaimUnavailable *bool) (ManagedSession, error) {
	if selectedClaimUnavailable != nil {
		*selectedClaimUnavailable = false
	}
	lifetime, finish, e := c.beginArtifactTransfer(ctx)
	if e != nil {
		return ManagedSession{}, e
	}
	var admissionDone func()
	defer func() {
		finish()
		if admissionDone != nil {
			admissionDone()
		}
	}()
	admissionDone, e = c.beginManagedAction(lifetime, kind, wanted)
	if e != nil {
		return ManagedSession{}, e
	}
	owner, action, e := c.claimManagedOwner(lifetime, kind, wanted)
	if e != nil {
		// The exact sentinel here comes only from the claim SELECT's noRows
		// branch; its transaction rolled back and no setup/provider work ran.
		// Admission refusal above and all post-claim failures remain distinct.
		if selectedClaimUnavailable != nil && kind == fixedCPUPlannedKind && wanted != "" && owner.ID == "" && e == ErrManagedUnavailable && lifetime.Err() == nil {
			*selectedClaimUnavailable = true
		}
		return owner, e
	}
	finishOwner := func(change func(*ManagedSession) error, err error) (ManagedSession, error) {
		return c.managedFinish(lifetime, owner, change, err)
	}
	if action == "settle" || action == "retire-unsubmitted" {
		return finishOwner(nil, nil)
	}
	plan, err := c.managedPlan(lifetime, owner)
	if err != nil {
		return finishOwner(nil, err)
	}
	provider, err := setup(lifetime, owner, plan)
	if err != nil {
		return finishOwner(nil, err)
	}
	if !managedProviderPair(owner, provider) {
		return finishOwner(nil, fmt.Errorf("%w: owner/provider mismatch", ErrManagedInvalid))
	}
	if action == "collect" {
		if collect == nil {
			return finishOwner(nil, fmt.Errorf("%w: collector not installed", ErrManagedUnavailable))
		}
		progress, err := collect(lifetime, owner, provider)
		ack, ackErr := c.FiniteAcknowledgment(context.WithoutCancel(lifetime), owner.BundleDigest)
		allFinal := ackErr == nil && len(ack.Members) > 0
		for _, m := range ack.Members {
			if m.FinalDigest == "" {
				allFinal = false
			}
		}
		return finishOwner(func(current *ManagedSession) error {
			if len(progress.Cursor) > 4096 || progress.RetryAfter < 0 || progress.Complete && !current.ExecutionTerminal {
				return fmt.Errorf("%w: invalid collection result", ErrManagedInvalid)
			}
			// A private pending page can only be advanced/cleared by a fenced
			// checkpoint. Aggregate callback results never replace that state.
			if current.collectionPage != nil && (progress.Cursor != current.Cursor || progress.Complete) {
				return fmt.Errorf("%w: aggregate result skips pending collection page", ErrManagedInvalid)
			}
			// Per-entry durable progress wins over an older aggregate/error result.
			if current.Cursor == owner.Cursor {
				current.Cursor = progress.Cursor
			} else if progress.Cursor != "" && progress.Cursor != current.Cursor {
				return fmt.Errorf("%w: collection checkpoint conflict", ErrManagedInvalid)
			}
			current.CollectionComplete = current.CollectionComplete || progress.Complete
			if due := managedRetry(progress.RetryAfter); due.After(current.NextDue) {
				current.NextDue = due
			}
			if current.ExecutionTerminal && current.CollectionComplete {
				// Ordinary final receipts, not provider status, authorize member handoff.
				if ackErr != nil {
					return ackErr
				}
				if allFinal {
					current.Phase = ManagedClosed
				} else {
					current.Phase = ManagedUnresolved
				}
			} else if current.ExecutionTerminal {
				current.Phase = ManagedCollecting
			} else {
				current.Phase = ManagedRunning
			}
			return nil
		}, err)
	}
	// Control/staging IO uses the existing transfer admission. The outer lifetime
	// protects metadata commits; this nested existing claim bounds provider IO.
	ioCtx, release, e := c.BeginArtifactTransfer(lifetime, "")
	if e != nil {
		return finishOwner(func(current *ManagedSession) error {
			if action == "submit" {
				current.Phase = ManagedStaged
			}
			return nil
		}, e)
	}
	defer release()
	switch action {
	case "stage":
		plan, e := c.managedPlan(ioCtx, owner)
		if e != nil {
			return finishOwner(nil, e)
		}
		result, err := provider.Stage(ioCtx, plan)
		return finishOwner(func(current *ManagedSession) error {
			if e := result.Validate(plan); e != nil {
				if err != nil && result.Key == "" {
					return nil
				}
				return e
			}
			if current.Input != nil && result.Input != nil && *current.Input != *result.Input {
				return fmt.Errorf("%w: staged version changed", ErrManagedInvalid)
			}
			if result.Input != nil {
				ref := *result.Input
				current.Input = &ref
			}
			if result.Ready {
				current.Phase = ManagedStaged
			}
			current.NextDue = managedRetry(result.RetryAfter)
			return nil
		}, err)
	case "submit", "resolve":
		plan, e := c.managedPlan(ioCtx, owner)
		if e != nil {
			return finishOwner(nil, e)
		}
		if owner.Input == nil {
			return finishOwner(nil, fmt.Errorf("%w: submission without ready exact input", ErrManagedInvalid))
		}
		intent := kaggle.SubmissionIntent{Key: owner.SubmissionKey, Stage: plan, Input: *owner.Input}
		if kind == fixedCPUPlannedKind {
			e = kaggle.ValidateCPUSubmission(intent)
		} else {
			e = intent.Validate()
		}
		if e != nil {
			return finishOwner(nil, e)
		}
		if action == "submit" {
			for _, m := range plan.Bundle.Bundle.Members {
				if !m.Work.Assignment.ExecutionClocksOmitted() && !m.Work.Assignment.StopNewUnitsAt.After(time.Now()) {
					if kind == fixedCPUPlannedKind {
						return finishOwner(nil, nil)
					} // Fenced CPU finish retires only proven pre-intent reservations.
					return finishOwner(func(current *ManagedSession) error { current.Phase = ManagedUnresolved; return nil }, fmt.Errorf("%w: sealed start bound expired; no dispatch or owner release", ErrManagedUnavailable))
				}
			}
		}
		var result kaggle.SubmissionResult
		var err error
		if action == "submit" && kind == fixedCPUPlannedKind {
			if e = c.markCPUSubmitIntent(lifetime, owner); e != nil {
				if e == errCPUUnsubmittedExpired {
					return finishOwner(nil, nil)
				}
				return finishOwner(nil, e)
			}
		}
		if action == "submit" {
			result, err = provider.Submit(ioCtx, intent)
		} else {
			result, err = provider.ResolveSubmission(ioCtx, intent)
		}
		if kind == fixedCPUPlannedKind && result.Disposition == kaggle.NotDispatched {
			// Only the exact clean decoded refusal receipt is authority. A joined
			// read/cleanup/local failure must never become no-execution proof.
			if err != kaggle.ErrCPUCapacityRefused {
				return finishOwner(nil, errors.Join(err, ErrManagedInvalid))
			}
			return c.managedFinishAtomic(lifetime, owner, func(tx *sql.Tx, current *ManagedSession) error {
				return c.retireCPUCapacityRefusal(tx, current, plan, result)
			}, err)
		}
		return finishOwner(func(current *ManagedSession) error {
			if e := result.Validate(intent); e != nil {
				if err != nil && result.Key == "" {
					return nil
				}
				return e
			}
			if result.CandidateExecution != nil {
				if current.CandidateExecution != nil && *current.CandidateExecution != *result.CandidateExecution {
					return fmt.Errorf("%w: exact candidate changed", ErrManagedInvalid)
				}
				candidate := *result.CandidateExecution
				current.CandidateExecution = &candidate
			}
			switch result.Disposition {
			case kaggle.Found:
				if kind == fixedCPUPlannedKind && current.CandidateExecution != nil && *current.CandidateExecution != *result.Execution {
					return fmt.Errorf("%w: verified ref differs from retained candidate", ErrManagedInvalid)
				}
				ref := *result.Execution
				current.Execution = &ref
				current.Phase = ManagedRunning
			case kaggle.NotDispatched:
				current.Phase = ManagedStaged
			case kaggle.Unknown:
				current.Phase = ManagedSubmitting
			}
			current.NextDue = managedRetry(result.RetryAfter)
			return nil
		}, err)
	case "observe", "observe-redundant":
		if owner.Execution == nil {
			return finishOwner(nil, fmt.Errorf("%w: missing exact execution", ErrManagedInvalid))
		}
		result, err := provider.Observe(ioCtx, *owner.Execution)
		return finishOwner(func(current *ManagedSession) error {
			if e := result.Validate(*owner.Execution, owner.SubmissionKey, owner.BundleDigest); e != nil {
				if err != nil && result.SubmissionKey == "" {
					return nil
				}
				return e
			}
			if kind == fixedCPUPlannedKind && result.Terminal && err != nil {
				return nil
			}
			// CPU Observe qualifies logical terminal status against the original
			// exact private execution/source/input. It settles only external-slot
			// accounting; collection and ordinary member finality stay separate.
			if current.ExecutionTerminal && !result.Terminal {
				return fmt.Errorf("%w: terminal provider execution regressed", ErrManagedInvalid)
			}
			current.ExecutionTerminal = current.ExecutionTerminal || result.Terminal
			if result.TerminalStatus != "" && current.terminalStatus == "" {
				current.terminalStatus = result.TerminalStatus
				current.failureReason = result.FailureReason
				current.terminalObservedAt = time.Now().UTC().Truncate(time.Millisecond)
			}
			if current.ExecutionTerminal {
				current.SlotHeld = false
			}
			if action == "observe-redundant" {
				current.Phase = ManagedUnresolved
			} else {
				current.Phase = ManagedCollecting
			}
			current.NextDue = managedRetry(result.RetryAfter)
			return nil
		}, err)
	}
	return finishOwner(nil, fmt.Errorf("%w: unknown provider action", ErrManagedInvalid))
}
