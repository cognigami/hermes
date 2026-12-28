package controller

import (
	"database/sql"
	"errors"
)

// Assignment/unit is the charge identity. used_at_issue is immutable diagnostic
// context, never compared with the mutable aggregate budget after overlap/refund.
func ensureAssignmentUnitCharge(tx *sql.Tx, assignment, run, unit string) (int, error) {
	var used int
	err := tx.QueryRow("SELECT used_at_issue FROM assignment_unit_charges WHERE assignment_id=? AND unit_id=?", assignment, unit).Scan(&used)
	if err == nil {
		return used, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	var member int
	if err = tx.QueryRow("SELECT count(*) FROM members WHERE assignment_id=? AND run_id=? AND unit_id=?", assignment, run, unit).Scan(&member); err != nil {
		return 0, err
	}
	if member != 1 {
		return 0, errors.New("assignment charge lacks original membership")
	}
	// Legacy live reservations are frozen before admitting any overlapping owner.
	// A recorded cause already retains its original aggregate-at-issue snapshot.
	if err = tx.QueryRow("SELECT coalesce((SELECT max(attempt_no) FROM resource_failures WHERE assignment_id=? AND run_id=? AND unit_id=?),(SELECT attempts FROM unit_attempts WHERE run_id=? AND unit_id=?))", assignment, run, unit, run, unit).Scan(&used); err != nil {
		return 0, err
	}
	if used < 1 {
		return 0, errors.New("assignment reservation has no charged attempt")
	}
	_, err = tx.Exec("INSERT INTO assignment_unit_charges(assignment_id,run_id,unit_id,used_at_issue) VALUES(?,?,?,?)", assignment, run, unit, used)
	return used, err
}
func freezeOutstandingUnitCharges(tx *sql.Tx, run, unit string) error {
	rows, err := tx.Query("SELECT assignment_id FROM owners WHERE run_id=? AND unit_id=? ORDER BY assignment_id", run, unit)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, id := range ids {
		if _, err = ensureAssignmentUnitCharge(tx, id, run, unit); err != nil {
			return err
		}
	}
	return nil
}
func refundAssignmentUnitCharge(tx *sql.Tx, assignment, run, unit string) error {
	if _, err := ensureAssignmentUnitCharge(tx, assignment, run, unit); err != nil {
		return err
	}
	changed, err := tx.Exec("UPDATE assignment_unit_charges SET refunded=1 WHERE assignment_id=? AND run_id=? AND unit_id=? AND refunded=0", assignment, run, unit)
	if err != nil {
		return err
	}
	n, err := changed.RowsAffected()
	if err != nil || n == 0 {
		return err
	}
	if _, err = tx.Exec("UPDATE unit_attempts SET attempts=max(attempts-1,0) WHERE run_id=? AND unit_id=?", run, unit); err != nil {
		return err
	}
	return restoreOrdinaryInterruptedRetryUnitBlocker(tx, assignment, run, unit)
}
