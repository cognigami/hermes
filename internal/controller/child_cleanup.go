package controller

import (
	"context"
	"os/exec"
)

func (claim *ChildClaim) cleanupBeforeStart(ctx context.Context) error {
	return claim.controller.finishOwnedCleanup(ctx, func(metadata context.Context) error {
		if err := claim.CancelBeforeStart(metadata); err != nil {
			return err
		}
		return claim.CleanupScratch(metadata)
	})
}

func (claim *ChildClaim) cleanupFailedStart(ctx context.Context, cmd *exec.Cmd, startErr error) error {
	return claim.controller.finishOwnedCleanup(ctx, func(metadata context.Context) error {
		if err := claim.ObserveStartFailure(metadata, cmd, startErr); err != nil {
			return err
		}
		return claim.CleanupScratch(metadata)
	})
}
