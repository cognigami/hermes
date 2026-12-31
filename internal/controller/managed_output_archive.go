package controller

import (
	"context"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// This read-only projection uses the original source, not current rendering or
// setup. No claim, input checkpoint, provider observation or owner mutation is
// needed to establish the immutable archive/publication binding.
func (c *Controller) managedOutputArchiveOwner(ctx context.Context, action contracts.DownloadAction) (ManagedSession, kaggle.CPUSourceBinding, error) {
	var empty kaggle.CPUSourceBinding
	owner, err := c.managedLogOwner(ctx, action.OwnerID)
	if err != nil {
		return owner, empty, err
	}
	exact := owner.Execution
	if owner.BundleID != action.BundleID || owner.BundleDigest != action.BundleDigest || owner.PreparedSource.Digest != action.PreparedSourceDigest || exact.Owner != action.ExecutionOwner || exact.Slug != action.ExecutionSlug || exact.Version != action.ExecutionVersion || exact.Private != action.ExecutionPrivate {
		return owner, empty, ErrManagedInvalid
	}
	binding, err := c.managedCPUOriginalSourceBinding(ctx, owner)
	return owner, binding, err
}
