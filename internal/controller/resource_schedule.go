package controller

import (
	"database/sql"
	"errors"
	"hermes/internal/contracts"
	"time"
)

func hasOrdinaryDomainRejection(tx *sql.Tx, run, unit string) (bool, error) {
	var count int
	err := tx.QueryRow(`SELECT count(*) FROM candidates c
 WHERE c.run_id=? AND c.unit_id=? AND c.state='rejected'
 AND NOT EXISTS(SELECT 1 FROM resource_failures f
  WHERE f.assignment_id=c.assignment_id AND f.unit_id=c.unit_id)`, run, unit).Scan(&count)
	return count != 0, err
}

// A positively refunded, never-executed reservation does not supersede
// the last charged attempt's existing resource-retry authority/backoff.
// Scheduling and inspection use the same metadata-only lookup.
func resourceRetryAfter(tx *sql.Tx, run, unit string) (*time.Time, error) {
	var after string
	err := tx.QueryRow(`SELECT next_after FROM resource_failures f JOIN assignments a ON a.id=f.assignment_id
 WHERE f.run_id=? AND f.unit_id=? AND f.assignment_id=(SELECT assignment_id FROM members m
  WHERE m.run_id=f.run_id AND m.unit_id=f.unit_id
  AND NOT EXISTS(SELECT 1 FROM assignment_unit_charges charge
   WHERE charge.assignment_id=m.assignment_id AND charge.unit_id=m.unit_id AND charge.refunded!=0)
  ORDER BY m.rowid DESC LIMIT 1)
 AND (a.final IS NOT NULL OR EXISTS(SELECT 1 FROM terminal_evidence t WHERE t.assignment_id=a.id))
 ORDER BY f.rowid DESC LIMIT 1`, run, unit).Scan(&after)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	at, err := time.Parse(time.RFC3339Nano, after)
	if err != nil {
		return nil, err
	}
	return &at, nil
}

func (c *Controller) resourceReady(tx *sql.Tx, run, unit string) (bool, error) {
	return c.resourceReadyWithOrdinaryInterruptedRetry(tx, run, unit, false)
}

func (c *Controller) resourceReadyWithOrdinaryInterruptedRetry(tx *sql.Tx, run, unit string, ordinaryRetry bool) (bool, error) {
	var attempts int
	var reason string
	e := tx.QueryRow("SELECT attempts,reason FROM unit_attempts WHERE run_id=? AND unit_id=?", run, unit).Scan(&attempts, &reason)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return false, e
	}
	limit, e := c.unitRetryLimit(tx, run, unit)
	if e != nil {
		return false, e
	}
	if attempts >= limit || (reason != "" && !isResourceWait(reason) && !(ordinaryRetry && reason == ordinaryInterruptedReason)) {
		return false, nil
	}
	var rejected int
	if e = tx.QueryRow("SELECT count(*) FROM candidates WHERE run_id=? AND unit_id=? AND state='rejected'", run, unit).Scan(&rejected); e != nil {
		return false, e
	}
	if rejected != 0 {
		// A typed infrastructure stop may authorize retry of its own failed
		// output, independent of validation order. An ordinary rejection from
		// another attempt cannot borrow that resource-retry authority.
		ordinaryRejected, err := hasOrdinaryDomainRejection(tx, run, unit)
		if err != nil {
			return false, err
		}
		if ordinaryRejected {
			return false, nil
		}
	}
	at, e := resourceRetryAfter(tx, run, unit)
	if e != nil {
		return false, e
	}
	if at == nil {
		return rejected == 0, nil
	}
	return !time.Now().Before(*at), nil
}
func (c *Controller) poll(tx *sql.Tx, p contracts.PollRequest) (any, error) {
	if p.SchemaVersion != 1 || !c.allowedWorker(p.WorkerID) || p.SessionID == "" || len(p.SessionID) > 256 || p.RetainedSpoolBytes < 0 || p.SpoolRevision < 0 || p.InventoryRevision < 0 {
		return nil, errors.New("invalid worker session/resource inventory")
	}
	// Connected inventory/receipt checks are not finite start authority.
	if _, e := c.validateRetained(tx, p); e != nil {
		return nil, e
	}
	work, e := c.reserveReadyAssignment(tx, reservationInventory{Worker: p.WorkerID, Session: p.SessionID, Key: p.RequestID, RetainedSpoolBytes: p.RetainedSpoolBytes, Covered: p.Retained})
	if e != nil {
		return nil, e
	}
	if work.Assignment != nil {
		policy, e := c.policy(tx)
		if e != nil {
			return nil, e
		}
		host, ok := approvalForWorker(policy, p.WorkerID)
		if !ok {
			return nil, errors.New("selected worker host approval missing")
		}
		if e = c.saveSpoolAccount(tx, host, p); e != nil {
			return nil, e
		}
	}
	return work, nil
}
