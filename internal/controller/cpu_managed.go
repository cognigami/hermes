package controller

import (
	"context"
	"errors"
	"fmt"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"io"
	"os"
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
	return c.advanceKaggleCPUOwnerWithClaimOutcome(ctx, wanted, setup, collect, nil)
}

func (c *Controller) advanceKaggleCPUOwnerWithClaimOutcome(ctx context.Context, wanted string, setup ManagedCPUSetup, collect ManagedCollectionFunc, selectedClaimUnavailable *bool) (ManagedSession, error) {
	if selectedClaimUnavailable != nil {
		*selectedClaimUnavailable = false
	}
	if setup == nil {
		return ManagedSession{}, fmt.Errorf("%w: CPU setup absent", ErrManagedUnavailable)
	}
	return c.advanceManagedOwnerWithClaimOutcome(ctx, fixedCPUPlannedKind, wanted, func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan) (kaggle.Provider, error) {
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
		// Only durable original evidence may become an exact recovery candidate.
		cfg.KnownExecution = known
		if cfg.InputStaging != nil {
			if cfg.QualifiedInput != nil {
				return nil, errors.New("automatic and supplied input modes conflict")
			}
			staging := *cfg.InputStaging
			staging.UploadOrigins = append([]string(nil), staging.UploadOrigins...)
			if owner.Phase == ManagedStaging {
				if pinned != nil || cfg.Source != (kaggle.PreparedSource{}) {
					return nil, errors.New("automatic staging cannot prepare notebook source before readiness")
				}
				state, err := c.prepareManagedCPUInput(ctx, owner, staging.Agent, staging.Dataset)
				if err != nil {
					return nil, err
				}
				manifest, err := c.managedCPUInputManifest(ctx, owner, state)
				if err != nil {
					return nil, err
				}
				allowed := append([]kaggle.CPUInputFile(nil), manifest.Files...)
				staging.Manifest, staging.Checkpoint = manifest, state.Clone()
				staging.SaveCheckpoint = func(checkpointCtx context.Context, next kaggle.CPUInputCheckpoint) (kaggle.CPUInputCheckpoint, error) {
					return c.saveManagedCPUInput(checkpointCtx, owner, next)
				}
				staging.OpenArtifact = func(openCtx context.Context, artifact contracts.Artifact) (*os.File, error) {
					if err := openCtx.Err(); err != nil {
						return nil, err
					}
					permitted := false
					for _, file := range allowed {
						permitted = permitted || file.Artifact == artifact
					}
					if !permitted {
						return nil, errors.New("artifact is outside original input manifest")
					}
					tx, err := c.db.BeginTx(context.WithoutCancel(openCtx), nil)
					if err != nil {
						return nil, err
					}
					err = c.managedCPUInputOwner(tx, owner)
					if err == nil {
						err = artifactExists(tx, artifact)
					}
					tx.Rollback()
					if err != nil {
						return nil, err
					}
					if err = openCtx.Err(); err != nil {
						return nil, err
					}
					file, err := c.store.Open(artifact.Digest)
					if err != nil {
						return nil, err
					}
					info, err := file.Stat()
					if err != nil || !info.Mode().IsRegular() || info.Size() != artifact.Size {
						return nil, errors.Join(errors.New("input artifact is not the original regular file"), err, file.Close())
					}
					return file, nil
				}
				cfg.InputStaging = &staging
				return kaggle.NewCPUHTTP(cfg)
			}
			state, _, err := c.loadManagedCPUInputOriginal(ctx, owner, staging.Agent, staging.Dataset)
			if err != nil {
				return nil, err
			}
			// This is a protected post-staging claim: only a successfully
			// persisted Ready result can move automatic input out of staging.
			// loadManagedCPUInputOriginal validates its original manifest and
			// checkpoint; a recorded create intent implies all uploads completed.
			// Exact observed readiness need not fabricate a lost create ACK.
			if !state.DatasetCreateStarted || owner.Input == nil || owner.Input.Validate() != nil || owner.Input.Owner != state.Dataset.Owner || owner.Input.Slug != state.Dataset.Slug || owner.Input.Version != 1 {
				return nil, errors.New("automatic input readiness is not bound to original dataset")
			}
			profileDigest, err := contracts.Digest(plan.Bundle.Bundle.KaggleCPU.Profile)
			if err != nil {
				return nil, err
			}
			cfg.QualifiedInput = &kaggle.ProvisionedCPUInput{Ref: *owner.Input, BundleDigest: owner.BundleDigest, ProfileDigest: profileDigest, Inventory: append([]contracts.Artifact(nil), plan.Bundle.Bundle.Blobs...)}
			cfg.InputStaging = nil
		} else {
			_, automatic, err := c.managedCPUInputOriginalSnapshot(ctx, owner)
			if err != nil {
				return nil, err
			}
			if automatic {
				return nil, errors.New("original automatic input mode cannot become supplied input")
			}
		}
		if pinned != nil {
			cfg.Source = *pinned
		}
		provider, e := kaggle.NewCPUHTTP(cfg)
		if e != nil {
			return nil, e
		}
		if cfg.QualifiedInput == nil {
			return nil, kaggle.ErrAttachmentUnverified
		}
		if owner.Input != nil && cfg.QualifiedInput.Ref != *owner.Input {
			return nil, errors.New("prepared input differs from original staged reference")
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
	}, collect, selectedClaimUnavailable)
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
	validPhase := owner.Phase == ManagedStaging
	if owner.Phase == ManagedStaged && owner.Input != nil && owner.Input.Validate() == nil {
		var private []byte
		if e = tx.QueryRow("SELECT input_stage FROM managed_sessions WHERE id=?", owner.ID).Scan(&private); e != nil {
			return e
		}
		validPhase = private != nil
	}
	if owner.ProviderKind != fixedCPUPlannedKind || owner.ActiveInstance != c.instance || owner.OperationRevision != claimed.OperationRevision || !validPhase {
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
	if owner.ProviderKind != fixedCPUPlannedKind || claimed.ProviderKind != fixedCPUPlannedKind || claimed.ActiveInstance != c.instance || owner.ActiveInstance != c.instance || owner.OperationRevision != claimed.OperationRevision || owner.Phase != ManagedStaged || claimed.Phase != ManagedStaged || owner.PreparedSource == nil || owner.BundleID != claimed.BundleID || owner.BundleDigest != claimed.BundleDigest || owner.StageKey != claimed.StageKey || owner.SubmissionKey != claimed.SubmissionKey || (claimed.PreparedSource != nil && *claimed.PreparedSource != *owner.PreparedSource) {
		return fmt.Errorf("%w: source must be pinned before submission intent", ErrManagedInvalid)
	}
	// Recheck the immutable start window in the SAME transaction as the
	// durable intent. Setup/transfer admission may have crossed it since claim.
	plan, expired, e := cpuUnsubmittedExpiryPlan(tx, owner)
	if e != nil {
		return e
	}
	if expired {
		if e = c.retireCPUUnsubmittedExpiry(tx, &owner, plan); e != nil {
			return e
		}
		if e = managedSave(tx, owner); e != nil {
			return e
		}
		if e = tx.Commit(); e != nil {
			return e
		}
		return errCPUUnsubmittedExpired
	}
	owner.Phase = ManagedSubmitting
	if e = managedSave(tx, owner); e != nil {
		return e
	}
	return tx.Commit()
}
