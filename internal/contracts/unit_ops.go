package contracts

import (
	"errors"
	"strings"
	"time"
)

// UnitStatus reports localized scheduling facts, not permission to start work.
// InspectionToken binds stored facts; elapsed wall time never changes the token.
type UnitStatus struct {
	SchemaVersion     int    `json:"schema_version"`
	RunID             string `json:"run_id"`
	UnitID            string `json:"unit_id"`
	SpecDigest        string `json:"spec_digest"`
	InspectionToken   string `json:"inspection_token"`
	AcceptedCandidate string `json:"accepted_candidate,omitempty"`
	// Owner is the lexically first assignment for legacy display only. Owners
	// reports every outstanding attempt; authority checks must inspect them all.
	Owner                           *UnitOwnerStatus      `json:"owner,omitempty"`
	Owners                          []UnitOwnerStatus     `json:"owners"`
	AttemptsUsed                    int                   `json:"attempts_used"`
	AttemptLimit                    int                   `json:"attempt_limit"`
	OperationalReason               string                `json:"operational_reason,omitempty"`
	DataLoss                        bool                  `json:"data_loss"`
	DependenciesMissing             int                   `json:"dependencies_missing"`
	Minimum                         ResourceVector        `json:"minimum"`
	RequireExclusive                bool                  `json:"require_exclusive"`
	MemoryStrictlyAbove             int64                 `json:"memory_strictly_above"`
	SpoolStrictlyAbove              int64                 `json:"spool_strictly_above"`
	NextAttemptAfter                *time.Time            `json:"next_attempt_after,omitempty"`
	ApprovedProfiles                []string              `json:"approved_profiles"`
	Blockers                        []string              `json:"blockers"`
	Candidates                      []UnitCandidateStatus `json:"candidates"`
	CandidateCount                  int                   `json:"candidate_count"`
	CandidatesTruncated             bool                  `json:"candidates_truncated"`
	TerminalFiniteOverlapRequest    string                `json:"terminal_finite_overlap_request,omitempty"`
	TerminalFiniteOverlapAssignment string                `json:"terminal_finite_overlap_assignment,omitempty"`
}
type UnitOwnerStatus struct {
	AssignmentID     string `json:"assignment_id"`
	AssignmentDigest string `json:"assignment_digest"`
	State            string `json:"state"`
}
type UnitCandidateStatus struct {
	Digest       string `json:"digest"`
	State        string `json:"state"`
	AttemptsUsed int    `json:"attempts_used"`
	AttemptLimit int    `json:"attempt_limit"`
	Reason       string `json:"reason,omitempty"`
}

// A repair may add zero or one attempt and monotonically raise future resource
// requirements. Explicit terminal-finite overlap authorizes one additional
// admitted attempt without retiring any original owner or granting attempts.
type TerminalFiniteOverlapOwner struct {
	AssignmentID     string `json:"assignment_id"`
	AssignmentDigest string `json:"assignment_digest"`
}
type TerminalFiniteOverlapRenewal struct {
	PredecessorRequestID string `json:"predecessor_request_id"`
	ConsumedAssignmentID string `json:"consumed_assignment_id"`
	RetiredOwnerID       string `json:"retired_owner_id"`
}
type TerminalFiniteOverlapApproval struct {
	AcceptDuplicateExecution bool                          `json:"accept_duplicate_execution"`
	Owners                   []TerminalFiniteOverlapOwner  `json:"owners"`
	Renewal                  *TerminalFiniteOverlapRenewal `json:"renewal,omitempty"`
}
type UnitRepairRequest struct {
	SchemaVersion           int                            `json:"schema_version"`
	RequestID               string                         `json:"request_id"`
	RunID                   string                         `json:"run_id"`
	UnitID                  string                         `json:"unit_id"`
	SpecDigest              string                         `json:"spec_digest"`
	ExpectedInspectionToken string                         `json:"expected_inspection_token"`
	GrantAttempts           int                            `json:"grant_attempts"`
	Minimum                 *ResourceVector                `json:"minimum,omitempty"`
	RequireExclusive        bool                           `json:"require_exclusive"`
	Reason                  string                         `json:"reason"`
	TerminalFiniteOverlap   *TerminalFiniteOverlapApproval `json:"terminal_finite_overlap,omitempty"`
}
type ValidationRetryRequest struct {
	SchemaVersion           int    `json:"schema_version"`
	RequestID               string `json:"request_id"`
	RunID                   string `json:"run_id"`
	UnitID                  string `json:"unit_id"`
	SpecDigest              string `json:"spec_digest"`
	ExpectedInspectionToken string `json:"expected_inspection_token"`
	CandidateDigest         string `json:"candidate_digest"`
	GrantAttempts           int    `json:"grant_attempts"`
	Reason                  string `json:"reason"`
}

func validateUnitOperation(schema int, request, run, unit, spec, token, reason string, grant int) error {
	if schema != Version || request == "" || len(request) > 256 || run == "" || len(run) > 256 || unit == "" || len(unit) > 256 || strings.ContainsAny(run+unit, "\x00\r\n") || !validDigest(spec) || !validDigest(token) || reason == "" || len(reason) > 4096 || grant < 0 || grant > 1 {
		return errors.New("invalid unit operation identity, inspection token or bounded grant")
	}
	return nil
}
func (r UnitRepairRequest) Validate() error {
	if err := validateUnitOperation(r.SchemaVersion, r.RequestID, r.RunID, r.UnitID, r.SpecDigest, r.ExpectedInspectionToken, r.Reason, r.GrantAttempts); err != nil {
		return err
	}
	if r.TerminalFiniteOverlap != nil {
		p := r.TerminalFiniteOverlap
		if !p.AcceptDuplicateExecution || len(p.Owners) == 0 || len(p.Owners) > MaxUnits || r.GrantAttempts != 0 || r.Minimum != nil || r.RequireExclusive {
			return errors.New("terminal finite overlap requires exact owners, explicit duplicate-risk consent and no attempt/resource grant")
		}
		if q := p.Renewal; q != nil {
			if !id(q.PredecessorRequestID) || !id(q.ConsumedAssignmentID) || !id(q.RetiredOwnerID) || q.PredecessorRequestID == r.RequestID {
				return errors.New("invalid explicit terminal finite overlap renewal")
			}
		}
		seen := map[string]bool{}
		for _, owner := range p.Owners {
			if !id(owner.AssignmentID) || !validDigest(owner.AssignmentDigest) || seen[owner.AssignmentID] {
				return errors.New("invalid or duplicate terminal finite overlap owner")
			}
			seen[owner.AssignmentID] = true
		}
	}
	if r.Minimum != nil {
		return r.Minimum.Validate()
	}
	return nil
}
func (r ValidationRetryRequest) Validate() error {
	if err := validateUnitOperation(r.SchemaVersion, r.RequestID, r.RunID, r.UnitID, r.SpecDigest, r.ExpectedInspectionToken, r.Reason, r.GrantAttempts); err != nil {
		return err
	}
	if !validDigest(r.CandidateDigest) {
		return errors.New("invalid exact validation candidate")
	}
	return nil
}
