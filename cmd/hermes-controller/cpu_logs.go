package main

import (
	"context"
	"strings"

	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
)

// All clients/auth/config have already been frozen before this read-only client
// factory exists. Explicit log and archive routes share it; unlike bind/setup,
// this path can never generate/pin source or stage input.
func cpuManagedLogSource(c *controller.Controller, entries []*cpuServiceEntry) controller.ManagedLogSource {
	if len(entries) == 0 {
		return nil
	}
	frozen := append([]*cpuServiceEntry(nil), entries...)
	return func(ctx context.Context, owner controller.ManagedSession) (*kaggle.CPUHTTP, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if owner.Execution == nil || owner.Execution.Validate() != nil || owner.Input == nil || owner.PreparedSource == nil {
			return nil, controller.ErrManagedUnavailable
		}
		var standing *controller.StandingCPUProvenance
		for _, entry := range frozen {
			prepared := entry.prepared
			cfg := prepared.cfg
			if cfg.StandingPlan != nil {
				if standing == nil {
					value, err := c.StandingKaggleCPUOwner(ctx, owner.ID)
					if err != nil {
						return nil, err
					}
					standing = &value
				}
				if standing.ServiceID != cfg.StandingPlan.ServiceID || standing.ConfigurationDigest != prepared.standingDigest || standing.Ordinal < 1 {
					continue
				}
				rendered, err := renderStandingCPU(cfg, standing.Ordinal)
				if err != nil {
					return nil, err
				}
				cfg = rendered
			} else {
				id := cfg.OwnerID
				if cfg.PlanRequest != nil {
					id = cfg.PlanRequest.Identity().OwnerID
				}
				if id != owner.ID {
					continue
				}
			}
			if cfg.HTTP.Owner != owner.Execution.Owner || cfg.HTTP.Slug != owner.Execution.Slug {
				return nil, controller.ErrManagedUnavailable
			}
			if cfg.Input != nil {
				if cfg.Input.Ref != *owner.Input || cfg.Input.BundleDigest != owner.BundleDigest {
					return nil, controller.ErrManagedUnavailable
				}
			} else if cfg.InputStaging == nil || owner.Input.Owner != cfg.InputStaging.Dataset.Owner || owner.Input.Slug != cfg.InputStaging.Dataset.Slug || owner.Input.Version != 1 || !owner.Input.Private {
				return nil, controller.ErrManagedUnavailable
			}
			// Source/plan metadata are validated by the controller route. The
			// previously verified execution is the identity, never a source hint.
			base := prepared.base
			base.Owner, base.Slug = cfg.HTTP.Owner, cfg.HTTP.Slug
			base.Source = kaggle.PreparedSource{}
			base.InputStaging, base.QualifiedInput = nil, nil
			exact := *owner.Execution
			base.KnownExecution = &exact
			if strings.ContainsAny(exact.Owner+exact.Slug, "/\\?#\r\n") {
				return nil, controller.ErrManagedUnavailable
			}
			return kaggle.NewCPUHTTP(base)
		}
		return nil, controller.ErrManagedUnavailable
	}
}
