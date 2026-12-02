package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"

	"hermes/internal/contracts"
	"hermes/internal/operatoractions"
)

// managedDownloadAction reads one owner's original metadata and current durable
// clean-429 evidence. It neither reads artifact bytes nor grants recovery rights.
func (c *Controller) managedDownloadAction(tx *sql.Tx, id string) (contracts.DownloadAction, bool, error) {
	var action contracts.DownloadAction
	owner, err := managedLoad(tx, id)
	if err != nil {
		return action, false, err
	}
	if owner.ProviderKind != fixedCPUPlannedKind || owner.Execution == nil || owner.PreparedSource == nil {
		return action, false, nil
	}
	if owner.Execution.Validate() != nil || !owner.Execution.Private || owner.PreparedSource.Validate() != nil || owner.PreparedSource.Size < 1 {
		return action, false, ErrManagedInvalid
	}
	if err = artifactExists(tx, *owner.PreparedSource); err != nil {
		return action, false, err
	}
	var body []byte
	if err = tx.QueryRow(`SELECT manifest FROM finite_exports WHERE bundle_id=? AND digest=?`, owner.BundleID, owner.BundleDigest).Scan(&body); err != nil {
		return action, false, err
	}
	var envelope contracts.FiniteBundleEnvelope
	if err = contracts.Decode(bytes.NewReader(body), &envelope); err != nil {
		return action, false, err
	}
	if err = envelope.Validate(); err != nil {
		return action, false, err
	}
	identity := (contracts.KaggleCPUPlanRequest{BundleID: owner.BundleID}).Identity()
	if envelope.BundleDigest != owner.BundleDigest || envelope.Bundle.KaggleCPU == nil || envelope.Bundle.KaggleCPU.OwnerID != owner.ID || identity.OwnerID != owner.ID || envelope.Bundle.WorkerID != identity.WorkerID || envelope.Bundle.SessionID != identity.SessionID || envelope.Bundle.HostID != identity.HostID {
		return action, false, ErrManagedInvalid
	}
	var eligible int
	err = tx.QueryRow(`SELECT count(*) FROM managed_collection_blocks b
 JOIN members m ON m.assignment_id=b.assignment_id AND m.unit_id=b.unit_id
 JOIN finite_members fm ON fm.assignment_id=m.assignment_id JOIN finite_exports fe ON fe.revision=fm.export_revision
 WHERE b.owner_id=? AND b.bundle_digest=? AND b.execution=? AND b.status=429
 AND b.operation_revision BETWEEN 1 AND ? AND fe.digest=?
 AND NOT EXISTS(SELECT 1 FROM acceptances a WHERE a.run_id=m.run_id AND a.unit_id=m.unit_id)
 AND NOT EXISTS(SELECT 1 FROM candidates c WHERE c.run_id=m.run_id AND c.unit_id=m.unit_id AND c.state!='rejected')`, id, owner.BundleDigest, encoded(*owner.Execution), owner.OperationRevision, owner.BundleDigest).Scan(&eligible)
	if err != nil || eligible == 0 {
		return action, false, err
	}
	ack, err := finiteAck(tx, owner.BundleDigest)
	if err != nil {
		return action, false, err
	}
	allFinal := len(ack.Members) == len(envelope.Bundle.Members)
	for _, member := range ack.Members {
		allFinal = allFinal && member.FinalDigest != ""
	}
	if allFinal {
		return action, false, nil
	}
	page, err := contracts.SavedOutputsPage(owner.Execution.Owner, owner.Execution.Slug)
	if err != nil {
		return action, false, err
	}
	unknown := false
	action = contracts.DownloadAction{Kind: "manual_saved_outputs", OwnerID: owner.ID, BundleID: owner.BundleID, BundleDigest: owner.BundleDigest, PreparedSourceDigest: owner.PreparedSource.Digest, ExecutionOwner: owner.Execution.Owner, ExecutionSlug: owner.Execution.Slug, ExecutionVersion: owner.Execution.Version, ExecutionPrivate: true, NotebookURL: page, InventoryKnown: &unknown, ReasonCode: "collection_http429", HumanState: "outstanding"}
	action.ID = action.Identity()
	return action, true, nil
}

// ProjectManagedDownloadAction projects an advisory request on the controller
// host/account. The boolean is true only after successful creation/exact replay.
// All directory/file work follows the completed, joined metadata snapshot.
func (c *Controller) ProjectManagedDownloadAction(ctx context.Context, ownerID string) (bool, error) {
	lifetime, finish, err := c.beginArtifactTransfer(ctx)
	if err != nil {
		return false, err
	}
	defer finish()
	if err = lifetime.Err(); err != nil {
		return false, err
	}
	tx, err := c.db.BeginTx(context.WithoutCancel(lifetime), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return false, err
	}
	action, eligible, readErr := c.managedDownloadAction(tx, ownerID)
	if err = errors.Join(readErr, tx.Rollback()); err != nil {
		return false, err
	}
	if !eligible {
		return false, nil
	}
	if err = lifetime.Err(); err != nil {
		return false, err
	}
	if err = c.writeManagedDownloadActions([]contracts.DownloadAction{action}); err != nil {
		return false, err
	}
	return true, nil
}

// ProjectPendingDownloadActions scans one keyset page of current collection
// facts, including unresolved/backed-off owners, independently of provider work.
// The caller advances its ephemeral cursor only after success; a short page wraps.
func (c *Controller) ProjectPendingDownloadActions(ctx context.Context, afterOwnerID string) (string, error) {
	lifetime, finish, err := c.beginArtifactTransfer(ctx)
	if err != nil {
		return afterOwnerID, err
	}
	defer finish()
	if err = lifetime.Err(); err != nil {
		return afterOwnerID, err
	}
	tx, err := c.db.BeginTx(context.WithoutCancel(lifetime), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return afterOwnerID, err
	}
	defer tx.Rollback()
	rows, err := tx.Query(`SELECT b.owner_id FROM managed_collection_blocks b JOIN managed_sessions s ON s.id=b.owner_id
 WHERE b.owner_id>? AND s.phase!='closed' GROUP BY b.owner_id ORDER BY b.owner_id LIMIT 64`, afterOwnerID)
	if err != nil {
		return afterOwnerID, err
	}
	var owners []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return afterOwnerID, errors.Join(err, rows.Close())
		}
		owners = append(owners, id)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return afterOwnerID, err
	}
	var actions []contracts.DownloadAction
	for _, id := range owners {
		action, eligible, err := c.managedDownloadAction(tx, id)
		if err != nil {
			return afterOwnerID, err
		}
		if eligible {
			actions = append(actions, action)
		}
	}
	if err = tx.Rollback(); err != nil {
		return afterOwnerID, err
	}
	if err = lifetime.Err(); err != nil {
		return afterOwnerID, err
	}
	if err = c.writeManagedDownloadActions(actions); err != nil {
		return afterOwnerID, err
	}
	if len(owners) == 64 {
		return owners[len(owners)-1], nil
	}
	return "", nil
}

// File preparation follows the completed snapshot and performs one AddAll,
// retaining the same directory guards and immutable bindings as point projection.
func (c *Controller) writeManagedDownloadActions(actions []contracts.DownloadAction) error {
	if len(actions) == 0 {
		return nil
	}
	file, err := c.OperatorActionsPath()
	if err != nil {
		return err
	}
	root, err := operatoractions.PrivateDirectory(filepath.Dir(file))
	if err != nil {
		return &OperatorActionFileError{cause: err}
	}
	parent, err := managedDownloadDirectory(root, "operator-downloads")
	if err != nil {
		return &OperatorActionFileError{cause: err}
	}
	for i := range actions {
		destination, err := managedDownloadDirectory(parent, actions[i].OwnerID)
		if err != nil {
			return &OperatorActionFileError{cause: err}
		}
		actions[i].Destination = destination
		if err = actions[i].Validate(); err != nil {
			return err
		}
	}
	if err = operatoractions.AddAll(file, actions); err != nil {
		return &OperatorActionFileError{cause: err}
	}
	return nil
}

func managedDownloadDirectory(parent, leaf string) (string, error) {
	path := filepath.Join(parent, leaf)
	if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return "", err
	}
	return operatoractions.PrivateDirectory(path)
}
