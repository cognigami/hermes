package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"hermes/internal/contracts"
)

// A retry must not overlap an unexited validator or discard retained scratch.
// Read only current live/retained claims, not terminal validator history.
func validationRetryCleanupProven(tx *sql.Tx, candidate string) error {
	rows, err := tx.Query(`SELECT id,resources FROM validator_claims WHERE exited=0
 UNION SELECT v.id,v.resources FROM controller_storage s JOIN validator_claims v ON v.id=s.claim_id WHERE s.claim_id IS NOT NULL`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var body []byte
		if err = rows.Scan(&id, &body); err != nil {
			return err
		}
		var claim childResources
		if err = json.Unmarshal(body, &claim); err != nil {
			return err
		}
		if claim.Role == "validator" && claim.Reference == candidate {
			return errors.New("validator exit and scratch cleanup are not proven")
		}
	}
	return rows.Err()
}
func (c *Controller) RetryValidation(ctx context.Context, r contracts.ValidationRetryRequest) (contracts.UnitStatus, error) {
	var out contracts.UnitStatus
	if err := r.Validate(); err != nil {
		return out, err
	}
	body, err := c.mutate(ctx, "operator", r.RequestID, r, func(tx *sql.Tx) (any, error) {
		current, err := c.unitStatus(tx, r.RunID, r.UnitID)
		if err != nil {
			return nil, err
		}
		if current.SpecDigest != r.SpecDigest || current.InspectionToken != r.ExpectedInspectionToken {
			return nil, ErrUnitInspectionConflict
		}
		if current.AcceptedCandidate != "" {
			return nil, ErrUnitRepairUnsafe
		}
		var definition []byte
		if err = tx.QueryRow("SELECT definition FROM definitions WHERE unit_id=?", r.UnitID).Scan(&definition); err != nil {
			return nil, err
		}
		var pinned contracts.Unit
		if err = json.Unmarshal(definition, &pinned); err != nil {
			return nil, err
		}
		if pinned.Runtime != c.cfg.Runtime || pinned.Validator != c.cfg.Validator {
			return nil, errors.New("the pinned validator/runtime is not configured; repair configuration first")
		}
		var run, unit, state string
		var attempts, extra int
		if err = tx.QueryRow("SELECT c.run_id,c.unit_id,c.state,c.attempts,coalesce(g.extra_attempts,0) FROM candidates c LEFT JOIN candidate_retry_grants g ON g.candidate=c.digest WHERE c.digest=?", r.CandidateDigest).Scan(&run, &unit, &state, &attempts, &extra); err != nil {
			return nil, err
		}
		if run != r.RunID || unit != r.UnitID || state != "operational_failed" {
			return nil, errors.New("only the exact operationally failed candidate can retry validation")
		}
		oldLimit, err := checkedAttemptLimit(3, extra)
		if err != nil {
			return nil, err
		}
		if attempts < oldLimit {
			return nil, errors.New("candidate still has automatic validation attempts; manual retry requires exhaustion")
		}
		if err = validationRetryCleanupProven(tx, r.CandidateDigest); err != nil {
			return nil, err
		}
		extra, err = checkedAttemptLimit(extra, r.GrantAttempts)
		if err != nil {
			return nil, err
		}
		limit, err := checkedAttemptLimit(3, extra)
		if err != nil {
			return nil, err
		}
		if attempts >= limit {
			return nil, errors.New("validation attempt budget exhausted; an explicit additional attempt is required")
		}
		if r.GrantAttempts != 0 {
			if _, err = tx.Exec("INSERT INTO candidate_retry_grants VALUES(?,?) ON CONFLICT(candidate) DO UPDATE SET extra_attempts=excluded.extra_attempts", r.CandidateDigest, extra); err != nil {
				return nil, err
			}
		}
		// The original candidate, attempt count, raw blobs, owner and verdict history
		// remain intact. The ordinary validator queue owns the next actual attempt.
		if _, err = tx.Exec("UPDATE candidates SET state='pending' WHERE digest=? AND state='operational_failed'", r.CandidateDigest); err != nil {
			return nil, err
		}
		return c.unitStatus(tx, r.RunID, r.UnitID)
	})
	if err != nil {
		return out, err
	}
	err = contracts.Decode(bytes.NewReader(body), &out)
	return out, err
}
