package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"

	"hermes/internal/controller/kaggle"
)

// Every independent cause must be an actual remote HTTP429. A local/close/read
// failure or cancellation sibling cannot manufacture inaccessible-result authority.
func cleanCollection429(err error) bool {
	if err == nil {
		return false
	}
	switch e := err.(type) {
	case *kaggle.CPUHTTPError:
		return e.Status == 429 && completeCollection429Body(e.Unwrap())
	case *kaggle.CPUResponseCloseError, *kaggle.CPUResponseReadError:
		return false
	}
	if many, ok := err.(interface{ Unwrap() []error }); ok {
		children := many.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !cleanCollection429(child) {
				return false
			}
		}
		return true
	}
	if one, ok := err.(interface{ Unwrap() error }); ok {
		return cleanCollection429(one.Unwrap())
	}
	return false
}

// HTTP status owns ordinary remote format errors, but never an incomplete
// body, cancellation, transport/read or independent cleanup cause nested inside
// that HTTP error. This is deliberately stricter than service retry policy.
func completeCollection429Body(err error) bool {
	if err == nil {
		return true
	}
	switch err.(type) {
	case *kaggle.CPUResponseReadError, *kaggle.CPUResponseCloseError, net.Error:
		return false
	}
	if err == context.Canceled || err == context.DeadlineExceeded || err == io.EOF || err == io.ErrUnexpectedEOF {
		return false
	}
	if many, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range many.Unwrap() {
			if !completeCollection429Body(cause) {
				return false
			}
		}
		return true
	}
	if one, ok := err.(interface{ Unwrap() error }); ok {
		return completeCollection429Body(one.Unwrap())
	}
	return true
}

type collectionFailure struct {
	assignment, unit, operation string
	cause                       error
}

func (e *collectionFailure) Error() string { return e.cause.Error() }
func (e *collectionFailure) Unwrap() error { return e.cause }
func collectionFailureScopes(err error, out *[]*collectionFailure) {
	if scoped, ok := err.(*collectionFailure); ok {
		*out = append(*out, scoped)
		return
	}
	if many, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range many.Unwrap() {
			collectionFailureScopes(child, out)
		}
		return
	}
	if one, ok := err.(interface{ Unwrap() error }); ok {
		collectionFailureScopes(one.Unwrap(), out)
	}
}
func collectionFactFence(tx *sql.Tx, c *Controller, owner ManagedSession) error {
	current, err := managedLoad(tx, owner.ID)
	if err != nil {
		return err
	}
	if current.ActiveInstance != c.instance || current.ActiveInstance != owner.ActiveInstance || current.OperationRevision != owner.OperationRevision || current.Phase != ManagedCollecting || current.Execution == nil || owner.Execution == nil || *current.Execution != *owner.Execution || current.BundleDigest != owner.BundleDigest {
		return fmt.Errorf("%w: stale collection blocker", ErrManagedInvalid)
	}
	return nil
}
func (c *Controller) clearCollectionBlock(ctx context.Context, owner ManagedSession, assignment, unit, operation string) error {
	tx, err := c.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = collectionFactFence(tx, c, owner); err != nil {
		return err
	}
	if unit != "" {
		_, err = tx.Exec("DELETE FROM managed_collection_blocks WHERE owner_id=? AND assignment_id=? AND unit_id=?", owner.ID, assignment, unit)
	} else if assignment != "" {
		_, err = tx.Exec("DELETE FROM managed_collection_blocks WHERE owner_id=? AND assignment_id=? AND operation=?", owner.ID, assignment, operation)
	} else {
		_, err = tx.Exec("DELETE FROM managed_collection_blocks WHERE owner_id=? AND operation=?", owner.ID, operation)
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}
func (c *Controller) recordCollection429(ctx context.Context, owner ManagedSession, result error) error {
	if owner.ProviderKind != fixedCPUPlannedKind || !cleanCollection429(result) {
		return nil
	}
	var scopes []*collectionFailure
	collectionFailureScopes(result, &scopes)
	if len(scopes) == 0 {
		return nil
	}
	tx, err := c.db.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = collectionFactFence(tx, c, owner); err != nil {
		return err
	}
	for _, scope := range scopes {
		rows, e := tx.Query(`SELECT m.assignment_id,m.unit_id FROM members m JOIN finite_members f ON f.assignment_id=m.assignment_id JOIN finite_exports x ON x.revision=f.export_revision WHERE x.digest=? AND (?='' OR m.assignment_id=?) AND (?='' OR m.unit_id=?)`, owner.BundleDigest, scope.assignment, scope.assignment, scope.unit, scope.unit)
		if e != nil {
			return e
		}
		type target struct{ assignment, unit string }
		var targets []target
		for rows.Next() {
			var t target
			if e = rows.Scan(&t.assignment, &t.unit); e != nil {
				rows.Close()
				return e
			}
			targets = append(targets, t)
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return e
		}
		if len(targets) == 0 {
			return errors.New("collection blocker has no original member")
		}
		for _, target := range targets {
			_, err = tx.Exec(`INSERT INTO managed_collection_blocks VALUES(?,?,?,?,?,?,?,429) ON CONFLICT(owner_id,assignment_id,unit_id) DO UPDATE SET execution=excluded.execution,bundle_digest=excluded.bundle_digest,operation_revision=excluded.operation_revision,operation=CASE WHEN managed_collection_blocks.operation='blob' THEN 'blob' ELSE excluded.operation END`, owner.ID, target.assignment, target.unit, encoded(*owner.Execution), owner.BundleDigest, owner.OperationRevision, scope.operation)
			if err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

// covered permits an already admitted replacement to satisfy OTHER members of
// a demand frontier. The target itself always requires ALL current owners blocked.
func unitOwnersInaccessible(tx *sql.Tx, run, unit string, covered bool) (bool, error) {
	if _, approved, err := terminalFiniteOverlapUsable(tx, run, unit); err != nil || approved {
		return approved, err
	}
	var retained int
	if err := tx.QueryRow("SELECT count(*) FROM candidates WHERE run_id=? AND unit_id=? AND state!='rejected'", run, unit).Scan(&retained); err != nil {
		return false, err
	}
	if retained != 0 {
		return false, nil
	}
	rows, err := tx.Query(`SELECT a.id,coalesce(s.manifest,x''),coalesce(b.execution,x''),coalesce(b.bundle_digest,''),coalesce(b.operation_revision,0),EXISTS(SELECT 1 FROM demand_replacements d WHERE d.assignment_id=a.id AND d.run_id=o.run_id AND d.unit_id=o.unit_id)
 FROM owners o JOIN assignments a ON a.id=o.assignment_id LEFT JOIN finite_members f ON f.assignment_id=a.id LEFT JOIN finite_exports e ON e.revision=f.export_revision LEFT JOIN managed_sessions s ON s.bundle_digest=e.digest LEFT JOIN managed_collection_blocks b ON b.owner_id=s.id AND b.assignment_id=a.id AND b.unit_id=o.unit_id WHERE o.run_id=? AND o.unit_id=? ORDER BY a.id`, run, unit)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		count++
		var assignment, bundle string
		var manifest, execution []byte
		var revision int64
		var replacement bool
		if err = rows.Scan(&assignment, &manifest, &execution, &bundle, &revision, &replacement); err != nil {
			return false, err
		}
		if covered && replacement {
			continue
		}
		if len(manifest) == 0 || len(execution) == 0 {
			return false, nil
		}
		var owner ManagedSession
		if err = json.Unmarshal(manifest, &owner); err != nil {
			return false, err
		}
		if owner.ProviderKind != fixedCPUPlannedKind || owner.Execution == nil || owner.PreparedSource == nil || owner.BundleDigest != bundle || revision < 1 || revision > owner.OperationRevision || !bytes.Equal(execution, encoded(*owner.Execution)) {
			return false, nil
		}
	}
	return count > 0, rows.Err()
}
func frontierBlocked(tx *sql.Tx, run string, units []string) (bool, error) {
	if len(units) == 0 {
		return false, nil
	}
	for _, unit := range units {
		blocked, err := unitOwnersInaccessible(tx, run, unit, true)
		if err != nil || !blocked {
			return false, err
		}
	}
	return true, nil
}
func stringRows(tx *sql.Tx, query string, args ...any) ([]string, error) {
	rows, err := tx.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var value string
		if err = rows.Scan(&value); err != nil {
			return nil, err
		}
		out = append(out, value)
	}
	return out, rows.Err()
}

func (c *Controller) demandReplacementWitness(tx *sql.Tx, run, unit string) ([]byte, bool, error) {
	approval, usable, err := terminalFiniteOverlapUsable(tx, run, unit)
	if err != nil {
		return nil, false, err
	}
	if approval.RequestID != "" {
		// This exact operator approval is terminal-only, including when
		// recorded prospectively against a known executing original.
		if !usable {
			return nil, false, nil
		}
		return encoded([]any{"operator-terminal-finite-overlap", approval.RequestID, approval.Bindings}), true, nil
	}
	// Recovery does not grant scientific domain retries. A late negative A must
	// not be hidden by a newer D's infrastructure backoff/profile eligibility.
	// Already-admitted replacements remain owned and may still win validation.
	var rejected bool
	if err := tx.QueryRow("SELECT EXISTS(SELECT 1 FROM candidates WHERE run_id=? AND unit_id=? AND state='rejected')", run, unit).Scan(&rejected); err != nil {
		return nil, false, err
	}
	if rejected {
		return nil, false, nil
	}
	blocked, err := unitOwnersInaccessible(tx, run, unit, false)
	if err != nil || !blocked {
		return nil, false, err
	}
	// The inverse dependency index examines only dependents of this exact value.
	dependents, err := stringRows(tx, `SELECT d.unit_id FROM dependencies d WHERE d.run_id=? AND d.prerequisite=? AND NOT EXISTS(SELECT 1 FROM acceptances a WHERE a.run_id=d.run_id AND a.unit_id=d.unit_id) AND NOT EXISTS(SELECT 1 FROM target_controls t WHERE t.kind='run' AND t.target=d.run_id AND t.action='drain') ORDER BY d.unit_id`, run, unit)
	if err != nil {
		return nil, false, err
	}
	for _, dependent := range dependents {
		missing, e := stringRows(tx, `SELECT d.prerequisite FROM dependencies d WHERE d.run_id=? AND d.unit_id=? AND NOT EXISTS(SELECT 1 FROM acceptances a WHERE a.run_id=d.run_id AND a.unit_id=d.prerequisite) ORDER BY d.prerequisite`, run, dependent)
		if e != nil {
			return nil, false, e
		}
		if ok, e := frontierBlocked(tx, run, missing); e != nil {
			return nil, false, e
		} else if ok {
			return encoded([]any{"dependent", run, dependent, missing}), true, nil
		}
	}
	// Workflows are an optional feature installed only by normal workflow setup.
	// Absence is not an SQL failure or permission to create future workflow demand.
	var workflows bool
	if err = tx.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='workflows')").Scan(&workflows); err != nil {
		return nil, false, err
	}
	if !workflows {
		return nil, false, nil
	}
	var workflow string
	var revision, stage int64
	err = tx.QueryRow(`SELECT w.id,w.revision,w.current_stage FROM workflows w JOIN workflow_stages s ON s.workflow_id=w.id AND s.ordinal=w.current_stage WHERE w.state='active' AND s.run_id=? AND NOT EXISTS(SELECT 1 FROM target_controls t WHERE t.kind='run' AND t.target=s.run_id AND t.action='drain')`, run).Scan(&workflow, &revision, &stage)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	frontier, err := stringRows(tx, `SELECT u.unit_id FROM run_units u WHERE u.run_id=? AND u.ready=1 AND NOT EXISTS(SELECT 1 FROM acceptances a WHERE a.run_id=u.run_id AND a.unit_id=u.unit_id) ORDER BY u.unit_id`, run)
	if err != nil {
		return nil, false, err
	}
	if ok, e := frontierBlocked(tx, run, frontier); e != nil {
		return nil, false, e
	} else if ok {
		return encoded([]any{"workflow-current-stage", workflow, revision, stage, run, frontier}), true, nil
	}
	return nil, false, nil
}
