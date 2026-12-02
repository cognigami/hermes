package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// These private helpers run under the caller's existing managed-operation
// lifetime. They never take a provider transfer slot. Metadata-only checkpoints
// must finish after cancellation; manifest publication still uses the original
// cancellable context and ordinary charged artifact ingress.
func (c *Controller) managedCPUInputOwner(tx *sql.Tx, claimed ManagedSession) error {
	return c.managedCPUInputClaim(tx, claimed, true)
}

// Read-only recovery may inspect the same original input after staging. Writes
// and preparation remain restricted to the original staging operation.
func (c *Controller) managedCPUInputClaim(tx *sql.Tx, claimed ManagedSession, stagingOnly bool) error {
	owner, err := managedLoad(tx, claimed.ID)
	if err != nil {
		return err
	}
	if stagingOnly && claimed.Phase != ManagedStaging {
		return errors.New("private input writes require staging ownership")
	}
	switch claimed.Phase {
	case ManagedStaging, ManagedStaged, ManagedSubmitting, ManagedRunning, ManagedCollecting:
	case ManagedUnresolved:
		// Read the already acknowledged original checkpoint solely for exact
		// observation of an all-accepted redundant execution. Staging writes,
		// unknown candidates and unaccepted notebook members remain forbidden.
		if stagingOnly || claimed.Execution == nil || owner.Execution == nil || *claimed.Execution != *owner.Execution || claimed.Input == nil || owner.Input == nil || *claimed.Input != *owner.Input || claimed.PreparedSource == nil || owner.PreparedSource == nil || *claimed.PreparedSource != *owner.PreparedSource {
			return errors.New("unresolved private input read requires exact original execution")
		}
		accepted, err := notebookAllAccepted(tx, owner)
		if err != nil {
			return err
		}
		if !accepted {
			return errors.New("unresolved private input read requires all notebook units accepted")
		}
	default:
		return errors.New("private input read requires an active original operation")
	}
	if claimed.ProviderKind != fixedCPUPlannedKind || claimed.ActiveInstance != c.instance ||
		owner.ProviderKind != fixedCPUPlannedKind || owner.Phase != claimed.Phase || owner.ActiveInstance != c.instance || owner.OperationRevision != claimed.OperationRevision ||
		owner.BundleID != claimed.BundleID || owner.BundleDigest != claimed.BundleDigest || owner.StageKey != claimed.StageKey {
		return errors.New("stale or foreign private input checkpoint operation")
	}
	return nil
}
func managedCPUInputRead(tx *sql.Tx, id string) (kaggle.CPUInputCheckpoint, bool, error) {
	var state kaggle.CPUInputCheckpoint
	var body []byte
	if err := tx.QueryRow("SELECT input_stage FROM managed_sessions WHERE id=?", id).Scan(&body); err != nil {
		return state, false, err
	}
	if body == nil {
		return state, false, nil
	}
	if err := contracts.Decode(bytes.NewReader(body), &state); err != nil {
		return state, false, errors.New("invalid private input checkpoint metadata")
	}
	return state.Clone(), true, nil
}
func (c *Controller) managedCPUInputSnapshot(ctx context.Context, claimed ManagedSession) (kaggle.CPUInputCheckpoint, bool, error) {
	tx, err := c.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return kaggle.CPUInputCheckpoint{}, false, err
	}
	defer tx.Rollback()
	if err = c.managedCPUInputOwner(tx, claimed); err != nil {
		return kaggle.CPUInputCheckpoint{}, false, err
	}
	return managedCPUInputRead(tx, claimed.ID)
}
func (c *Controller) managedCPUInputCatalog(tx *sql.Tx, claimed ManagedSession, manifest kaggle.CPUInputManifest, ref *contracts.Artifact) error {
	if err := c.managedCPUInputOwner(tx, claimed); err != nil {
		return err
	}
	for _, file := range manifest.Files {
		if err := artifactExists(tx, file.Artifact); err != nil {
			return err
		}
	}
	if ref != nil {
		return artifactExists(tx, *ref)
	}
	return nil
}
func (c *Controller) managedCPUInputWrite(tx *sql.Tx, claimed ManagedSession, state kaggle.CPUInputCheckpoint) error {
	body, err := json.Marshal(state)
	if err != nil || len(body) > contracts.MaxMetadataBytes {
		return errors.New("invalid private input checkpoint encoding")
	}
	result, err := tx.Exec("UPDATE managed_sessions SET input_stage=? WHERE id=? AND provider_kind=? AND phase=? AND active_instance=? AND operation_revision=?", body, claimed.ID, fixedCPUPlannedKind, ManagedStaging, c.instance, claimed.OperationRevision)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed != 1 {
		return errors.New("private input checkpoint lost operation ownership")
	}
	return c.commit(tx, "cpu-input-checkpoint")
}

func (c *Controller) prepareManagedCPUInput(ctx context.Context, claimed ManagedSession, agent contracts.Artifact, dataset kaggle.CPUInputDatasetSpec) (kaggle.CPUInputCheckpoint, error) {
	var empty kaggle.CPUInputCheckpoint
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	previous, exists, err := c.managedCPUInputSnapshot(ctx, claimed)
	if err != nil {
		return empty, err
	}
	plan, err := c.managedPlan(ctx, claimed)
	if err != nil {
		return empty, err
	}
	manifest, err := kaggle.BuildCPUInputManifest(plan, agent)
	if err != nil {
		return empty, err
	}
	body, err := json.Marshal(manifest)
	if err != nil || len(body) > contracts.MaxMetadataBytes {
		return empty, errors.New("input manifest exceeds metadata bound")
	}
	ref := contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/json"}
	initial := kaggle.CPUInputCheckpoint{SchemaVersion: 1, Manifest: ref, Dataset: dataset, Uploads: make([]kaggle.CPUInputUploadState, len(manifest.Files))}
	if err = initial.Validate(manifest); err != nil {
		return empty, err
	}
	if exists && (previous.Manifest != ref || previous.Dataset != dataset) {
		return empty, errors.New("original private input preparation changed")
	}
	tx, err := c.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return empty, err
	}
	if exists {
		err = c.managedCPUInputCatalog(tx, claimed, manifest, &ref)
	} else {
		err = c.managedCPUInputCatalog(tx, claimed, manifest, nil)
	}
	tx.Rollback()
	if err != nil {
		return empty, err
	}
	if exists {
		if err = previous.Validate(manifest); err != nil {
			return empty, err
		}
		return previous.Clone(), nil
	}
	// No transaction or provider transfer slot spans charged publication.
	if err = c.PublishArtifact(ctx, ref.Digest, ref.Size, "", bytes.NewReader(body)); err != nil {
		return empty, err
	}
	tx, err = c.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	if err = c.managedCPUInputCatalog(tx, claimed, manifest, &ref); err != nil {
		return empty, err
	}
	previous, exists, err = managedCPUInputRead(tx, claimed.ID)
	if err != nil {
		return empty, err
	}
	if exists {
		if previous.Manifest != ref || previous.Dataset != dataset {
			return empty, errors.New("original private input preparation changed")
		}
		if err = previous.Validate(manifest); err != nil {
			return empty, err
		}
		return previous.Clone(), nil
	}
	if err = c.managedCPUInputWrite(tx, claimed, initial); err != nil {
		return empty, err
	}
	return initial.Clone(), nil
}

// Read only the bounded nonsecret manifest artifact outside SQL transactions.
// No original input/runtime payload is opened or rehashed during checkpoints.
func (c *Controller) managedCPUInputManifest(ctx context.Context, claimed ManagedSession, state kaggle.CPUInputCheckpoint) (kaggle.CPUInputManifest, error) {
	var manifest kaggle.CPUInputManifest
	ref := state.Manifest
	if ref.Validate() != nil || ref.MediaType != "application/json" || ref.Size < 1 || ref.Size > contracts.MaxMetadataBytes {
		return manifest, errors.New("invalid input manifest reference")
	}
	plan, err := c.managedPlan(context.WithoutCancel(ctx), claimed)
	if err != nil {
		return manifest, err
	}
	file, err := c.store.Open(ref.Digest)
	if err != nil {
		return manifest, err
	}
	body, readErr := io.ReadAll(io.LimitReader(file, ref.Size+1))
	err = errors.Join(readErr, file.Close())
	if err != nil {
		return manifest, err
	}
	if int64(len(body)) != ref.Size || contracts.Hash(body) != ref.Digest {
		return manifest, errors.New("input manifest bytes do not match original reference")
	}
	if err = contracts.Decode(bytes.NewReader(body), &manifest); err != nil {
		return manifest, errors.New("invalid input manifest metadata")
	}
	if len(manifest.Files) == 0 {
		return manifest, errors.New("input manifest is empty")
	}
	if err = manifest.Validate(plan, manifest.Files[0].Artifact); err != nil {
		return manifest, err
	}
	if err = state.Validate(manifest); err != nil {
		return manifest, err
	}
	return manifest, nil
}
func (c *Controller) loadManagedCPUInput(ctx context.Context, claimed ManagedSession) (kaggle.CPUInputCheckpoint, error) {
	var empty kaggle.CPUInputCheckpoint
	state, exists, err := c.managedCPUInputSnapshot(ctx, claimed)
	if err != nil {
		return empty, err
	}
	if !exists {
		return empty, ErrManagedUnavailable
	}
	manifest, err := c.managedCPUInputManifest(ctx, claimed, state)
	if err != nil {
		return empty, err
	}
	tx, err := c.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	if err = c.managedCPUInputCatalog(tx, claimed, manifest, &state.Manifest); err != nil {
		return empty, err
	}
	return state.Clone(), nil
}
func (c *Controller) saveManagedCPUInput(ctx context.Context, claimed ManagedSession, next kaggle.CPUInputCheckpoint) (kaggle.CPUInputCheckpoint, error) {
	var empty kaggle.CPUInputCheckpoint
	next = next.Clone()
	previous, exists, err := c.managedCPUInputSnapshot(ctx, claimed)
	if err != nil {
		return empty, err
	}
	if !exists {
		return empty, errors.New("private input preparation is absent")
	}
	manifest, err := c.managedCPUInputManifest(ctx, claimed, previous)
	if err != nil {
		return empty, err
	}
	if err = next.ValidateNext(previous, manifest); err != nil {
		return empty, err
	}
	tx, err := c.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	if err = c.managedCPUInputCatalog(tx, claimed, manifest, &previous.Manifest); err != nil {
		return empty, err
	}
	current, exists, err := managedCPUInputRead(tx, claimed.ID)
	if err != nil {
		return empty, err
	}
	if !exists {
		return empty, errors.New("private input preparation disappeared")
	}
	if err = next.ValidateNext(current, manifest); err != nil {
		return empty, err
	}
	if err = c.managedCPUInputWrite(tx, claimed, next); err != nil {
		return empty, err
	}
	return next.Clone(), nil
}

func (c *Controller) managedCPUInputOriginalSnapshot(ctx context.Context, claimed ManagedSession) (kaggle.CPUInputCheckpoint, bool, error) {
	tx, err := c.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return kaggle.CPUInputCheckpoint{}, false, err
	}
	defer tx.Rollback()
	if err = c.managedCPUInputClaim(tx, claimed, false); err != nil {
		return kaggle.CPUInputCheckpoint{}, false, err
	}
	return managedCPUInputRead(tx, claimed.ID)
}

func (c *Controller) loadManagedCPUInputOriginal(ctx context.Context, claimed ManagedSession, agent contracts.Artifact, dataset kaggle.CPUInputDatasetSpec) (kaggle.CPUInputCheckpoint, kaggle.CPUInputManifest, error) {
	var empty kaggle.CPUInputManifest
	state, exists, err := c.managedCPUInputOriginalSnapshot(ctx, claimed)
	if err != nil {
		return state, empty, err
	}
	if !exists {
		return state, empty, errors.New("original automatic input preparation is absent")
	}
	manifest, err := c.managedCPUInputManifest(ctx, claimed, state)
	if err != nil {
		return state, empty, err
	}
	plan, err := c.managedPlan(context.WithoutCancel(ctx), claimed)
	if err != nil {
		return state, empty, err
	}
	if state.Dataset != dataset {
		return state, empty, errors.New("original automatic dataset intent changed")
	}
	if err = manifest.Validate(plan, agent); err != nil {
		return state, empty, err
	}
	tx, err := c.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return state, empty, err
	}
	defer tx.Rollback()
	if err = c.managedCPUInputClaim(tx, claimed, false); err != nil {
		return state, empty, err
	}
	for _, file := range manifest.Files {
		if err = artifactExists(tx, file.Artifact); err != nil {
			return state, empty, err
		}
	}
	if err = artifactExists(tx, state.Manifest); err != nil {
		return state, empty, err
	}
	return state.Clone(), manifest, nil
}
