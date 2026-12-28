package controller

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"time"

	"hermes/internal/contracts"
)

func (c *Controller) UnitStatus(ctx context.Context, run, unit string) (contracts.UnitStatus, error) {
	if run == "" || len(run) > 256 || unit == "" || len(unit) > 256 || strings.ContainsAny(run+unit, "\x00\r\n") {
		return contracts.UnitStatus{}, errors.New("bounded run/unit identity required")
	}
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return contracts.UnitStatus{}, err
	}
	defer tx.Rollback()
	return c.unitStatus(tx, run, unit)
}
func (c *Controller) unitStatus(tx *sql.Tx, run, unit string) (contracts.UnitStatus, error) {
	return c.unitSchedulingFacts(tx, run, unit)
}
func unitRequirement(tx *sql.Tx, run, unit string) (contracts.UnitResourceRequirement, error) {
	var requirement contracts.UnitResourceRequirement
	var body []byte
	err := tx.QueryRow("SELECT manifest FROM resource_requirements WHERE run_id=? AND unit_id=?", run, unit).Scan(&body)
	if errors.Is(err, sql.ErrNoRows) {
		return requirement, nil
	}
	if err != nil {
		return requirement, err
	}
	err = json.Unmarshal(body, &requirement)
	return requirement, err
}

// Resource fit is not admission: current observations, live reservations,
// capability/enforcement checks and controller capacity still gate scheduling.
func (c *Controller) unitApprovedProfiles(tx *sql.Tx, run, unit string, floor unitOperationalFloor) ([]string, error) {
	requirement, err := unitRequirement(tx, run, unit)
	if err != nil {
		return nil, err
	}
	policy, err := c.policy(tx)
	if err != nil {
		return nil, err
	}
	known, err := knownInputSpool(tx, run, []contracts.UnitRef{{UnitID: unit}})
	if err != nil {
		return nil, err
	}
	var result []string
	for _, profile := range policy.Profiles {
		if !floor.fits(profile) || !requirement.Minimum.Fits(profile.Allocation.Resources) || (requirement.Minimum == (contracts.ResourceVector{}) && !profile.Conservative) || known > profile.Allocation.Resources.SpoolBytes || len(requirement.AllowedProfiles) > 0 && !contains(requirement.AllowedProfiles, profile.ID) {
			continue
		}
		for _, host := range policy.Hosts {
			if len(requirement.AllowedHosts) > 0 && !contains(requirement.AllowedHosts, host.HostID) {
				continue
			}
			required, err := host.Baseline.Add(profile.Allocation.Resources)
			if err != nil {
				return nil, err
			}
			if required.Fits(host.Limits) {
				result = append(result, profile.ID)
				break
			}
		}
	}
	sort.Strings(result)
	return result, nil
}

// Full inspection is used only by explicit unit operations and bounded current
// workflow graphs. Scheduler hot paths use unitRetryLimit/readUnitOperationalFloor.
// Candidate metadata is streamed into the token, never payloads or whole runs.
func (c *Controller) unitSchedulingFacts(tx *sql.Tx, run, unit string) (contracts.UnitStatus, error) {
	s := contracts.UnitStatus{SchemaVersion: 1, RunID: run, UnitID: unit, ApprovedProfiles: []string{}, Blockers: []string{}, Candidates: []contracts.UnitCandidateStatus{}}
	var definition []byte
	if err := tx.QueryRow("SELECT d.spec,d.definition FROM run_units u JOIN definitions d ON d.unit_id=u.unit_id WHERE u.run_id=? AND u.unit_id=?", run, unit).Scan(&s.SpecDigest, &definition); err != nil {
		return s, err
	}
	var immutable contracts.Unit
	if err := json.Unmarshal(definition, &immutable); err != nil {
		return s, err
	}
	err := tx.QueryRow("SELECT attempts,reason,data_loss FROM unit_attempts WHERE run_id=? AND unit_id=?", run, unit).Scan(&s.AttemptsUsed, &s.OperationalReason, &s.DataLoss)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return s, err
	}
	s.AttemptLimit, err = c.unitRetryLimit(tx, run, unit)
	if err != nil {
		return s, err
	}
	err = tx.QueryRow("SELECT candidate FROM acceptances WHERE run_id=? AND unit_id=?", run, unit).Scan(&s.AcceptedCandidate)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return s, err
	}
	if err = tx.QueryRow("SELECT count(*) FROM dependencies d WHERE d.run_id=? AND d.unit_id=? AND NOT EXISTS(SELECT 1 FROM acceptances a WHERE a.run_id=d.run_id AND a.unit_id=d.prerequisite)", run, unit).Scan(&s.DependenciesMissing); err != nil {
		return s, err
	}
	requirement, err := unitRequirement(tx, run, unit)
	if err != nil {
		return s, err
	}
	floor, err := readUnitOperationalFloor(tx, run, unit)
	if err != nil {
		return s, err
	}
	s.Minimum = maximumVector(requirement.Minimum, floor.Minimum)
	s.RequireExclusive = floor.Exclusive
	s.MemoryStrictlyAbove = floor.MemoryStrictlyAbove
	s.SpoolStrictlyAbove = floor.SpoolStrictlyAbove
	s.ApprovedProfiles, err = c.unitApprovedProfiles(tx, run, unit, floor)
	if err != nil {
		return s, err
	}
	if s.ApprovedProfiles == nil {
		s.ApprovedProfiles = []string{}
	}
	s.NextAttemptAfter, err = resourceRetryAfter(tx, run, unit)
	if err != nil {
		return s, err
	}
	var consumed sql.NullString
	err = tx.QueryRow("SELECT request_id,consumed_assignment FROM terminal_finite_overlap WHERE run_id=? AND unit_id=?", run, unit).Scan(&s.TerminalFiniteOverlapRequest, &consumed)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return s, err
	}
	s.TerminalFiniteOverlapAssignment = consumed.String
	var ownerEvidence [][]byte
	ownerRows, err := tx.Query(`SELECT a.id,a.manifest,a.final,coalesce(e.state,''),coalesce(e.manifest,x''),coalesce(t.manifest,x''),coalesce(c.last_grant,0),coalesce(c.revision,0)
 FROM owners o JOIN assignments a ON a.id=o.assignment_id LEFT JOIN execution_reports e ON e.assignment_id=a.id LEFT JOIN terminal_evidence t ON t.assignment_id=a.id LEFT JOIN assignment_controls c ON c.assignment_id=a.id WHERE o.run_id=? AND o.unit_id=? ORDER BY a.id`, run, unit)
	if err != nil {
		return s, err
	}
	s.Owners = []contracts.UnitOwnerStatus{}
	for ownerRows.Next() {
		var id, state string
		var manifest, final, report, terminal []byte
		var grant, control int64
		if err = ownerRows.Scan(&id, &manifest, &final, &state, &report, &terminal, &grant, &control); err != nil {
			ownerRows.Close()
			return s, err
		}
		var assignment contracts.Assignment
		if err = json.Unmarshal(manifest, &assignment); err != nil {
			ownerRows.Close()
			return s, err
		}
		digest, e := contracts.Digest(assignment)
		if e != nil {
			ownerRows.Close()
			return s, e
		}
		if state == "" {
			state = "owned"
		}
		if final != nil {
			state = "final_pending_retained_validation"
		}
		if len(terminal) > 0 {
			state = "terminal_pending_retained_validation"
		}
		s.Owners = append(s.Owners, contracts.UnitOwnerStatus{AssignmentID: id, AssignmentDigest: digest, State: state})
		ownerEvidence = append(ownerEvidence, encoded([]any{id, report, final, terminal, grant, control}))
	}
	err = ownerRows.Err()
	ownerRows.Close()
	if err != nil {
		return s, err
	}
	if len(s.Owners) > 0 {
		representative := s.Owners[0]
		s.Owner = &representative
	}
	rows, err := tx.Query(`SELECT c.digest,c.state,c.attempts,c.reason,coalesce(g.extra_attempts,0) FROM candidates c LEFT JOIN candidate_retry_grants g ON g.candidate=c.digest WHERE c.run_id=? AND c.unit_id=? ORDER BY c.digest`, run, unit)
	if err != nil {
		return s, err
	}
	candidateHash := sha256.New()
	encoder := json.NewEncoder(candidateHash)
	var retained, rejected int
	for rows.Next() {
		var candidate contracts.UnitCandidateStatus
		var extra int
		if err = rows.Scan(&candidate.Digest, &candidate.State, &candidate.AttemptsUsed, &candidate.Reason, &extra); err != nil {
			rows.Close()
			return s, err
		}
		candidate.AttemptLimit, err = checkedAttemptLimit(3, extra)
		if err != nil {
			rows.Close()
			return s, err
		}
		if err = encoder.Encode(candidate); err != nil {
			rows.Close()
			return s, err
		}
		s.CandidateCount++
		if candidate.State == "rejected" {
			rejected++
		} else {
			retained++
		}
		if len(s.Candidates) < 64 {
			s.Candidates = append(s.Candidates, candidate)
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return s, err
	}
	s.CandidatesTruncated = s.CandidateCount > len(s.Candidates)
	policy, err := c.policy(tx)
	if err != nil {
		return s, err
	}
	// The token includes stored facts, not time-derived blockers/elapsed fields.
	tokenInput := struct {
		Status            contracts.UnitStatus
		PolicyRevision    int64
		CandidateMetadata string
		OwnerEvidence     [][]byte
	}{s, policy.Revision, hex.EncodeToString(candidateHash.Sum(nil)), ownerEvidence}
	s.InspectionToken, err = contracts.Digest(tokenInput)
	if err != nil {
		return s, err
	}
	if s.AcceptedCandidate != "" {
		return s, nil
	}
	if s.Owner != nil {
		s.Blockers = append(s.Blockers, "owned: outstanding attempts retained; replacement requires approved demand-recovery evidence")
	}
	if retained > 0 {
		s.Blockers = append(s.Blockers, "retained validation: use existing candidates, not recomputation")
	}
	if s.DependenciesMissing > 0 {
		s.Blockers = append(s.Blockers, "dependencies not accepted")
	}
	if s.AttemptsUsed >= s.AttemptLimit {
		s.Blockers = append(s.Blockers, "attempt budget exhausted")
	}
	if s.OperationalReason == ordinaryInterruptedReason {
		retry, blocker, err := c.ordinaryInterruptedRetry(tx, run, contracts.UnitRef{UnitID: unit, SpecDigest: s.SpecDigest})
		if err != nil {
			return s, err
		}
		if blocker != "" {
			s.Blockers = append(s.Blockers, blocker)
		} else if retry != nil {
			fits, err := c.ordinaryRetryPlanningFit(tx, s.ApprovedProfiles, retry)
			if err != nil {
				return s, err
			}
			if !fits {
				s.Blockers = append(s.Blockers, "ordinary interrupted retry: no approved retry profile fits")
			} else {
				s.Blockers = append(s.Blockers, "ordinary interrupted retry: waiting approved placement/admission")
			}
		}
	} else if s.OperationalReason != "" && !isResourceWait(s.OperationalReason) && s.OperationalReason != "attempt budget exhausted" {
		s.Blockers = append(s.Blockers, s.OperationalReason)
	}
	if rejected > 0 {
		ordinaryRejected, err := hasOrdinaryDomainRejection(tx, run, unit)
		if err != nil {
			return s, err
		}
		if ordinaryRejected {
			s.Blockers = append(s.Blockers, "domain rejection: immutable verdict, not scheduling repair")
		}
	}
	if s.NextAttemptAfter != nil && time.Now().Before(*s.NextAttemptAfter) {
		s.Blockers = append(s.Blockers, "resource retry backoff")
	}
	if len(s.ApprovedProfiles) == 0 {
		s.Blockers = append(s.Blockers, "no approved resource profile fits; update policy")
	}
	if immutable.Runtime != c.cfg.Runtime {
		s.Blockers = append(s.Blockers, "unit runtime is not configured")
	}
	if len(s.Blockers) == 0 {
		s.Blockers = append(s.Blockers, "waiting approved placement/admission")
	}
	return s, nil
}
