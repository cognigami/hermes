package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"hermes/internal/contracts"
	"strings"
)

var ErrUnitInspectionConflict = errors.New("unit inspection is stale")
var ErrUnitRepairUnsafe = errors.New("unit repair is not safe for current scheduling facts")

// Narrow indexed helpers are shared by scheduling and explicit inspection.
// They never load candidate history, payloads, or an inspection token.
func (c *Controller) unitRetryLimit(tx *sql.Tx, run, unit string) (int, error) {
	var extra int
	if err := tx.QueryRow("SELECT coalesce((SELECT extra_attempts FROM unit_operational_overrides WHERE run_id=? AND unit_id=?),0)", run, unit).Scan(&extra); err != nil {
		return 0, err
	}
	return checkedAttemptLimit(c.cfg.MaxAttempts, extra)
}
func checkedAttemptLimit(base, extra int) (int, error) {
	if base < 0 || extra < 0 || base > int(^uint(0)>>1)-extra {
		return 0, errors.New("unit attempt grant overflow")
	}
	return base + extra, nil
}

type unitOperationalFloor struct {
	Minimum                                 contracts.ResourceVector
	MemoryStrictlyAbove, SpoolStrictlyAbove int64
	Exclusive                               bool
}

func readUnitOperationalFloor(tx *sql.Tx, run, unit string) (unitOperationalFloor, error) {
	var floor unitOperationalFloor
	var operator contracts.ResourceVector
	if err := tx.QueryRow("SELECT coalesce(max(memory_floor),0),coalesce(max(spool_floor),0),coalesce(max(min_cpu),0),coalesce(max(min_memory),0),coalesce(max(min_spool),0) FROM resource_failures WHERE run_id=? AND unit_id=?", run, unit).Scan(&floor.MemoryStrictlyAbove, &floor.SpoolStrictlyAbove, &floor.Minimum.CPUMilli, &floor.Minimum.MemoryBytes, &floor.Minimum.SpoolBytes); err != nil {
		return floor, err
	}
	err := tx.QueryRow("SELECT minimum_cpu,minimum_memory,minimum_spool,exclusive FROM unit_operational_overrides WHERE run_id=? AND unit_id=?", run, unit).Scan(&operator.CPUMilli, &operator.MemoryBytes, &operator.SpoolBytes, &floor.Exclusive)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return floor, err
	}
	floor.Minimum = maximumVector(floor.Minimum, operator)
	return floor, nil
}
func (f unitOperationalFloor) fits(profile contracts.ResourceProfile) bool {
	v := profile.Allocation.Resources
	return f.Minimum.Fits(v) && (!f.Exclusive || profile.Allocation.Exclusive) && (f.MemoryStrictlyAbove == 0 || v.MemoryBytes > f.MemoryStrictlyAbove) && (f.SpoolStrictlyAbove == 0 || v.SpoolBytes > f.SpoolStrictlyAbove)
}

func (c *Controller) RepairUnit(ctx context.Context, r contracts.UnitRepairRequest) (contracts.UnitStatus, error) {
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
		if r.TerminalFiniteOverlap != nil {
			return c.approveTerminalFiniteOverlap(tx, r, current)
		}
		if current.AcceptedCandidate != "" || len(current.Owners) != 0 {
			return nil, ErrUnitRepairUnsafe
		}
		if current.OperationalReason != "" && current.OperationalReason != "attempt budget exhausted" && !isResourceWait(current.OperationalReason) && !strings.HasPrefix(current.OperationalReason, "interrupted:") {
			return nil, errors.New("unrecognized scheduling blocker is not cleared by operational repair")
		}
		var retained int
		if err = tx.QueryRow("SELECT count(*) FROM candidates WHERE run_id=? AND unit_id=?", r.RunID, r.UnitID).Scan(&retained); err != nil {
			return nil, err
		}
		if retained != 0 {
			return nil, errors.New("retained candidates require validation recovery, not recomputation; domain rejection is immutable")
		}
		limit, err := checkedAttemptLimit(current.AttemptLimit, r.GrantAttempts)
		if err != nil {
			return nil, err
		}
		if current.AttemptsUsed >= limit {
			return nil, errors.New("attempt budget exhausted; an explicit additional attempt is required")
		}
		minimum := current.Minimum
		if r.Minimum != nil {
			if !minimum.Fits(*r.Minimum) {
				return nil, errors.New("operational minimum cannot decrease")
			}
			minimum = *r.Minimum
		}
		floor, err := readUnitOperationalFloor(tx, r.RunID, r.UnitID)
		if err != nil {
			return nil, err
		}
		floor.Minimum = maximumVector(floor.Minimum, minimum)
		floor.Exclusive = floor.Exclusive || r.RequireExclusive
		profiles, err := c.unitApprovedProfiles(tx, r.RunID, r.UnitID, floor)
		if err != nil {
			return nil, err
		}
		if len(profiles) == 0 {
			return nil, errors.New("no approved profile fits the requested operational floor; update resource policy first")
		}
		var extra int
		if err = tx.QueryRow("SELECT coalesce((SELECT extra_attempts FROM unit_operational_overrides WHERE run_id=? AND unit_id=?),0)", r.RunID, r.UnitID).Scan(&extra); err != nil {
			return nil, err
		}
		extra, err = checkedAttemptLimit(extra, r.GrantAttempts)
		if err != nil {
			return nil, err
		}
		if _, err = tx.Exec(`INSERT INTO unit_operational_overrides VALUES(?,?,?,?,?,?,?) ON CONFLICT(run_id,unit_id) DO UPDATE SET extra_attempts=excluded.extra_attempts,minimum_cpu=excluded.minimum_cpu,minimum_memory=excluded.minimum_memory,minimum_spool=excluded.minimum_spool,exclusive=excluded.exclusive`, r.RunID, r.UnitID, extra, floor.Minimum.CPUMilli, floor.Minimum.MemoryBytes, floor.Minimum.SpoolBytes, floor.Exclusive); err != nil {
			return nil, err
		}
		if _, err = tx.Exec("UPDATE unit_attempts SET reason='' WHERE run_id=? AND unit_id=?", r.RunID, r.UnitID); err != nil {
			return nil, err
		}
		var pkg string
		if err = tx.QueryRow("SELECT package_id FROM readiness_members WHERE run_id=? AND unit_id=?", r.RunID, r.UnitID).Scan(&pkg); err != nil {
			return nil, err
		}
		if err = enqueueReadyPackage(tx, r.RunID, pkg); err != nil {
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

// Optional operational grants preserve existing counters and immutable result
// history. Installation belongs to Controller.Open's existing schema transaction.
const unitOpsSchema = `
CREATE TABLE IF NOT EXISTS unit_operational_overrides(
 run_id TEXT NOT NULL,unit_id TEXT NOT NULL,extra_attempts INTEGER NOT NULL DEFAULT 0 CHECK(extra_attempts>=0),
 minimum_cpu INTEGER NOT NULL DEFAULT 0 CHECK(minimum_cpu>=0),minimum_memory INTEGER NOT NULL DEFAULT 0 CHECK(minimum_memory>=0),minimum_spool INTEGER NOT NULL DEFAULT 0 CHECK(minimum_spool>=0),
 exclusive INTEGER NOT NULL DEFAULT 0 CHECK(exclusive IN(0,1)),PRIMARY KEY(run_id,unit_id),FOREIGN KEY(run_id,unit_id) REFERENCES run_units(run_id,unit_id));
CREATE TABLE IF NOT EXISTS candidate_retry_grants(candidate TEXT PRIMARY KEY REFERENCES candidates(digest),extra_attempts INTEGER NOT NULL DEFAULT 0 CHECK(extra_attempts>=0));
CREATE TABLE IF NOT EXISTS terminal_finite_overlap(
 run_id TEXT NOT NULL,unit_id TEXT NOT NULL,request_id TEXT NOT NULL,manifest BLOB NOT NULL,
 consumed_assignment TEXT REFERENCES assignments(id),PRIMARY KEY(run_id,unit_id),
 FOREIGN KEY(run_id,unit_id) REFERENCES run_units(run_id,unit_id));
`
