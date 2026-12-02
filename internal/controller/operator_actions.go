package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"log"
	"path/filepath"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/operatoractions"
)

// OperatorActionFileError describes an advisory projection failure, not failure
// of accepted science or proof that a cancellation happened. Its local cause is
// preserved without putting private local paths into service status/log messages.
type OperatorActionFileError struct{ cause error }

func (e *OperatorActionFileError) Error() string {
	return "operator-action file unavailable; operator requests remain pending"
}
func (e *OperatorActionFileError) Unwrap() error { return e.cause }

// OperatorActionsPath is on the controller host and belongs to the controller
// account. There is no alternate path, directory-permission repair or hot reload.
func (c *Controller) OperatorActionsPath() (string, error) {
	root, err := filepath.Abs(c.cfg.Root)
	if err != nil {
		return "", err
	}
	return filepath.Join(root, "operator-actions.json"), nil
}

// operatorCancellationActions reads only current held CPU executions and their
// bounded original metadata. The existing slot limit bounds this set to 64;
// neither historical owners nor artifact/result bytes are scanned.
func (c *Controller) operatorCancellationActions(tx *sql.Tx) ([]contracts.DownloadAction, error) {
	rows, err := tx.Query(`SELECT manifest FROM managed_sessions INDEXED BY managed_kind_slots WHERE provider_kind=? AND slot_held=1 ORDER BY id LIMIT 65`, fixedCPUPlannedKind)
	if err != nil {
		return nil, err
	}
	var owners []ManagedSession
	for rows.Next() {
		var body []byte
		if err = rows.Scan(&body); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		var owner ManagedSession
		if err = contracts.Decode(bytes.NewReader(body), &owner); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		owners = append(owners, owner)
	}
	err = errors.Join(rows.Err(), rows.Close())
	if err != nil {
		return nil, err
	}
	if len(owners) > 64 {
		return nil, ErrManagedInvalid
	}
	actions := make([]contracts.DownloadAction, 0, len(owners))
	for _, owner := range owners {
		if owner.ExecutionTerminal || owner.Execution == nil || owner.PreparedSource == nil {
			continue
		}
		if owner.ProviderKind != fixedCPUPlannedKind || !owner.SlotHeld || owner.Execution.Validate() != nil || owner.PreparedSource.Validate() != nil || owner.PreparedSource.Size < 1 {
			return nil, ErrManagedInvalid
		}
		if err = artifactExists(tx, *owner.PreparedSource); err != nil {
			return nil, err
		}
		var body []byte
		if err = tx.QueryRow(`SELECT manifest FROM finite_exports WHERE bundle_id=? AND digest=?`, owner.BundleID, owner.BundleDigest).Scan(&body); err != nil {
			return nil, err
		}
		var envelope contracts.FiniteBundleEnvelope
		if err = contracts.Decode(bytes.NewReader(body), &envelope); err != nil {
			return nil, err
		}
		if err = envelope.Validate(); err != nil {
			return nil, err
		}
		identity := (contracts.KaggleCPUPlanRequest{BundleID: owner.BundleID}).Identity()
		if envelope.BundleDigest != owner.BundleDigest || envelope.Bundle.KaggleCPU == nil || envelope.Bundle.KaggleCPU.OwnerID != owner.ID || identity.OwnerID != owner.ID || envelope.Bundle.WorkerID != identity.WorkerID || envelope.Bundle.SessionID != identity.SessionID || envelope.Bundle.HostID != identity.HostID {
			return nil, ErrManagedInvalid
		}
		var missing int
		if err = tx.QueryRow(`SELECT count(*) FROM finite_members fm JOIN finite_exports fe ON fe.revision=fm.export_revision JOIN members m ON m.assignment_id=fm.assignment_id WHERE fe.digest=? AND NOT EXISTS(SELECT 1 FROM acceptances a WHERE a.run_id=m.run_id AND a.unit_id=m.unit_id)`, owner.BundleDigest).Scan(&missing); err != nil {
			return nil, err
		}
		if missing != 0 {
			continue
		}
		page, err := contracts.SavedOutputsPage(owner.Execution.Owner, owner.Execution.Slug)
		if err != nil {
			return nil, err
		}
		action := contracts.DownloadAction{Kind: "manual_cancel_execution", OwnerID: owner.ID, BundleID: owner.BundleID, BundleDigest: owner.BundleDigest, PreparedSourceDigest: owner.PreparedSource.Digest, ExecutionOwner: owner.Execution.Owner, ExecutionSlug: owner.Execution.Slug, ExecutionVersion: owner.Execution.Version, ExecutionPrivate: owner.Execution.Private, NotebookURL: page, ReasonCode: "all_members_redundant", HumanState: "outstanding"}
		action.ID = action.Identity()
		if err = action.Validate(); err != nil {
			return nil, err
		}
		actions = append(actions, action)
	}
	return actions, nil
}

// ProjectOperatorCancellationActions is a bounded local-file projection under
// joined root ownership. File I/O is outside SQL. Durable accepted/member/owner
// facts remain the source of truth, so a lost write is recoverable on restart.
func (c *Controller) ProjectOperatorCancellationActions(ctx context.Context) error {
	lifetime, finish, err := c.beginArtifactTransfer(ctx)
	if err != nil {
		return err
	}
	defer finish()
	if err = lifetime.Err(); err != nil {
		return err
	}
	tx, err := c.db.BeginTx(context.WithoutCancel(lifetime), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	actions, readErr := c.operatorCancellationActions(tx)
	err = errors.Join(readErr, tx.Rollback())
	if err != nil {
		return err
	}
	if len(actions) == 0 {
		return nil
	}
	if err = lifetime.Err(); err != nil {
		return err
	}
	path, err := c.OperatorActionsPath()
	if err != nil {
		return err
	}
	if err = operatoractions.AddAll(path, actions); err != nil {
		return &OperatorActionFileError{cause: err}
	}
	return nil
}

// RunOperatorActions maintains one advisory file, not a task queue or provider
// controller. Pending download projection does not depend on provider due work.
// Only local file errors are isolated; SQL/authority/invariant errors stay loud.
func (c *Controller) RunOperatorActions(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return ErrManagedInvalid
	}
	lifetime, finish, err := c.beginArtifactTransfer(ctx)
	if err != nil {
		return err
	}
	defer finish()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	fileFailed := false
	downloadAfter := ""
	for {
		if err = lifetime.Err(); err != nil {
			return err
		}
		err = c.ProjectOperatorCancellationActions(lifetime)
		if err == nil {
			var next string
			next, err = c.ProjectPendingDownloadActions(lifetime, downloadAfter)
			if err == nil {
				downloadAfter = next
			}
		}
		if err != nil {
			if _, ok := err.(*OperatorActionFileError); !ok {
				return err
			}
			if !fileFailed {
				log.Print("operator-action file unavailable; operator requests remain pending")
			}
			fileFailed = true
		} else {
			fileFailed = false
		}
		select {
		case <-lifetime.Done():
			return lifetime.Err()
		case <-ticker.C:
		}
	}
}
