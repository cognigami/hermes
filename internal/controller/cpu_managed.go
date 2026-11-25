package controller

import (
	"context"
	"errors"
	"fmt"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"io"
	"strings"
)

// ManagedCPUSetup is trusted local deployment configuration, not a request or
// provider registry. On recovery pinned is the original checked source; callers
// must not regenerate it from changed bootstrap paths/configuration.
type ManagedCPUSetup func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error)

func managedProviderPair(owner ManagedSession, provider kaggle.Provider) bool {
	return provider != nil && (owner.ProviderKind == kaggle.FakeNativeDarwin && provider.Kind() == kaggle.FakeNativeDarwin || owner.ProviderKind == fixedCPUPlannedKind && provider.Kind() == kaggle.CPUHTTPProtocol)
}

// AdvanceKaggleCPUSession performs one due CPU-family operation. It does not
// retag owners, start a service loop, discover credentials or free external
// notebook slots from raw status/SDK finals.
func (c *Controller) AdvanceKaggleCPUSession(ctx context.Context, setup ManagedCPUSetup, collect ManagedCollectionFunc) (ManagedSession, error) {
	return c.advanceKaggleCPUOwner(ctx, "", setup, collect)
}
func (c *Controller) advanceKaggleCPUOwner(ctx context.Context, wanted string, setup ManagedCPUSetup, collect ManagedCollectionFunc) (ManagedSession, error) {
	if setup == nil {
		return ManagedSession{}, fmt.Errorf("%w: CPU setup absent", ErrManagedUnavailable)
	}
	return c.advanceManagedOwnerWithProvider(ctx, fixedCPUPlannedKind, wanted, func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan) (kaggle.Provider, error) {
		var pinned *kaggle.PreparedSource
		if owner.PreparedSource != nil {
			source, e := c.loadManagedCPUSource(ctx, *owner.PreparedSource)
			if e != nil {
				return nil, e
			}
			pinned = &source
		}
		var presented *kaggle.PreparedSource
		if pinned != nil {
			copy := *pinned
			presented = &copy
		}
		var known *kaggle.Ref
		if owner.Execution != nil {
			copy := *owner.Execution
			known = &copy
		} else if owner.CandidateExecution != nil {
			copy := *owner.CandidateExecution
			known = &copy
		}
		provided := managedOwnerCopy(owner)
		// A separately decoded view isolates every nested plan slice/pointer,
		// while authoritative validation below keeps the original sealed plan.
		presentedPlan, e := c.managedPlan(ctx, owner)
		if e != nil {
			return nil, e
		}
		cfg, e := setup(ctx, provided, presentedPlan, presented)
		if e != nil {
			return nil, e
		}
		if pinned != nil {
			cfg.Source = *pinned
		}
		// Only durable original evidence may become an exact recovery candidate.
		cfg.KnownExecution = known
		provider, e := kaggle.NewCPUHTTP(cfg)
		if e != nil {
			return nil, e
		}
		if cfg.QualifiedInput == nil {
			return nil, kaggle.ErrAttachmentUnverified
		}
		intent := kaggle.SubmissionIntent{Key: owner.SubmissionKey, Stage: plan, Input: cfg.QualifiedInput.Ref}
		if e = provider.ValidatePreparedIntent(intent); e != nil {
			return nil, e
		}
		if pinned == nil {
			source := cfg.Source
			ref := contracts.Artifact{Digest: source.SHA256, Size: int64(len(source.Text)), MediaType: "text/x-python"}
			// Outer managed lifetime stays held. No provider transfer claim is held
			// here: ordinary charged publication works with TransferSlots=1.
			if e = c.PublishArtifact(ctx, ref.Digest, ref.Size, "", strings.NewReader(source.Text)); e != nil {
				return nil, e
			}
			if e = c.pinManagedCPUSource(ctx, owner, ref); e != nil {
				return nil, e
			}
		}
		return provider, nil
	}, collect)
}
func (c *Controller) loadManagedCPUSource(ctx context.Context, ref contracts.Artifact) (kaggle.PreparedSource, error) {
	if ref.Size < 0 || ref.Size > kaggle.MaxPreparedSourceBytes {
		return kaggle.PreparedSource{}, fmt.Errorf("%w: source size", ErrManagedInvalid)
	}
	tx, e := c.db.BeginTx(ctx, nil)
	if e != nil {
		return kaggle.PreparedSource{}, e
	}
	e = artifactExists(tx, ref)
	tx.Rollback()
	if e != nil {
		return kaggle.PreparedSource{}, e
	}
	file, e := c.store.Open(ref.Digest)
	if e != nil {
		return kaggle.PreparedSource{}, e
	}
	defer file.Close()
	body, e := io.ReadAll(io.LimitReader(file, ref.Size+1))
	if e != nil {
		return kaggle.PreparedSource{}, e
	}
	if int64(len(body)) != ref.Size {
		return kaggle.PreparedSource{}, errors.New("retained source size mismatch")
	}
	source, e := kaggle.ParseCPUPreparedSource(string(body))
	if e != nil {
		return source, e
	}
	if source.SHA256 != ref.Digest {
		return source, errors.New("retained source digest mismatch")
	}
	return source, nil
}
func (c *Controller) pinManagedCPUSource(ctx context.Context, claimed ManagedSession, ref contracts.Artifact) error {
	tx, e := c.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	owner, e := managedLoad(tx, claimed.ID)
	if e != nil {
		return e
	}
	if owner.ProviderKind != fixedCPUPlannedKind || owner.ActiveInstance != c.instance || owner.OperationRevision != claimed.OperationRevision || owner.Phase != ManagedStaging {
		return fmt.Errorf("%w: stale source preparation", ErrManagedInvalid)
	}
	if owner.PreparedSource != nil {
		if *owner.PreparedSource != ref {
			return fmt.Errorf("%w: prepared source changed", ErrManagedInvalid)
		}
		return nil
	}
	if e = artifactExists(tx, ref); e != nil {
		return e
	}
	copy := ref
	owner.PreparedSource = &copy
	if e = managedSave(tx, owner); e != nil {
		return e
	}
	return tx.Commit()
}
func (c *Controller) markCPUSubmitIntent(ctx context.Context, claimed ManagedSession) error {
	tx, e := c.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	owner, e := managedLoad(tx, claimed.ID)
	if e != nil {
		return e
	}
	if owner.ProviderKind != fixedCPUPlannedKind || owner.ActiveInstance != c.instance || owner.OperationRevision != claimed.OperationRevision || owner.Phase != ManagedStaged || owner.PreparedSource == nil {
		return fmt.Errorf("%w: source must be pinned before submission intent", ErrManagedInvalid)
	}
	owner.Phase = ManagedSubmitting
	if e = managedSave(tx, owner); e != nil {
		return e
	}
	return tx.Commit()
}
