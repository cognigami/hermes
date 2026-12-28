package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

const ordinaryInterruptedReason = "interrupted: explicit retry policy required"

// OrdinaryInterruptedRetryPolicy is startup-only local operational approval.
// It is not an application rule, an attempt grant, or an HTTP/SDK plan input.
// An absent policy disables new ordinary interrupted retries.
type OrdinaryInterruptedRetryPolicy struct {
	Enabled         bool                               `json:"enabled"`
	Scopes          []OrdinaryInterruptedRetryScope     `json:"scopes,omitempty"`
	MemoryIsolation *OrdinaryInterruptedRetryIsolation `json:"memory_isolation,omitempty"`
}

type OrdinaryInterruptedRetryScope struct {
	ServiceID           string   `json:"service_id"`
	ConfigurationDigest string   `json:"configuration_digest"`
	RunIDs              []string `json:"run_ids,omitempty"`
	// This is an absolute restrictive cap, never historical-base attestation.
	MaxTotalAttempts int `json:"max_total_attempts"`
}

type OrdinaryInterruptedRetryIsolation struct {
	ProfileIDs             []string `json:"profile_ids"`
	MaxIsolatedSealsPerUnit int      `json:"max_isolated_seals_per_unit"`
	// Empty means hold. Isolate conservatively also covers unknown notebook
	// classification, NEVER unknown member execution or an absent genuine FINAL.
	UnknownClassification string `json:"unknown_classification,omitempty"`
}

func (p *OrdinaryInterruptedRetryPolicy) UnmarshalJSON(data []byte) error {
	type plain OrdinaryInterruptedRetryPolicy
	var decoded plain
	if err := contracts.Decode(bytes.NewReader(data), &decoded); err != nil {
		return err
	}
	var present struct {
		Enabled *bool `json:"enabled"`
	}
	if err := json.Unmarshal(data, &present); err != nil || present.Enabled == nil {
		return errors.New("ordinary interrupted retry requires an explicit enabled boolean")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	if raw, present := fields["memory_isolation"]; present {
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return errors.New("ordinary interrupted retry isolation cannot be null")
		}
		var isolation map[string]json.RawMessage
		if err := json.Unmarshal(raw, &isolation); err != nil {
			return err
		}
		if value, present := isolation["unknown_classification"]; present && bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return errors.New("ordinary interrupted retry classification policy cannot be null")
		}
	}
	var scopes []map[string]json.RawMessage
	if raw, present := fields["scopes"]; present {
		if err := json.Unmarshal(raw, &scopes); err != nil {
			return err
		}
		for _, scope := range scopes {
			if runs, present := scope["run_ids"]; present && bytes.Equal(bytes.TrimSpace(runs), []byte("null")) {
				return errors.New("ordinary interrupted retry run scope cannot be null")
			}
		}
	}
	value := OrdinaryInterruptedRetryPolicy(decoded)
	if err := value.Validate(); err != nil {
		return err
	}
	*p = value
	return nil
}

func (p OrdinaryInterruptedRetryPolicy) Validate() error {
	if !p.Enabled {
		if len(p.Scopes) != 0 || p.MemoryIsolation != nil {
			return errors.New("disabled ordinary interrupted retry cannot contain approvals")
		}
		return nil
	}
	if len(p.Scopes) < 1 || len(p.Scopes) > 64 {
		return errors.New("ordinary interrupted retry requires 1 to 64 exact source scopes")
	}
	seen := map[string]bool{}
	for _, scope := range p.Scopes {
		key := scope.ServiceID + ":" + scope.ConfigurationDigest
		if !validStandingCPUService(scope.ServiceID) || !ingressDigest(scope.ConfigurationDigest) || seen[key] || scope.MaxTotalAttempts < 1 || scope.MaxTotalAttempts > 64 || len(scope.RunIDs) > 64 {
			return errors.New("invalid ordinary interrupted retry scope or restrictive attempt cap")
		}
		seen[key] = true
		runs := map[string]bool{}
		for _, run := range scope.RunIDs {
			if !validStandingCPUService(run) || runs[run] {
				return errors.New("invalid ordinary interrupted retry run scope")
			}
			runs[run] = true
		}
	}
	if isolation := p.MemoryIsolation; isolation != nil {
		if len(isolation.ProfileIDs) < 1 || len(isolation.ProfileIDs) > 64 || isolation.MaxIsolatedSealsPerUnit < 1 || isolation.MaxIsolatedSealsPerUnit > 64 || isolation.UnknownClassification != "" && isolation.UnknownClassification != "hold" && isolation.UnknownClassification != "isolate" {
			return errors.New("invalid ordinary interrupted retry isolation policy")
		}
		profiles := map[string]bool{}
		for _, id := range isolation.ProfileIDs {
			if !validStandingCPUService(id) || profiles[id] {
				return errors.New("invalid ordinary interrupted retry isolation profile")
			}
			profiles[id] = true
		}
	}
	return nil
}

type ordinaryInterruptedRetryApproval struct {
	Policy OrdinaryInterruptedRetryPolicy
	Digest string
}

// ConfigureOrdinaryInterruptedRetryPolicy owns a deep, immutable startup
// snapshot. It may be called once per controller instance, before serving work.
// Restart without this local approval disables new C seals, not old replay.
func (c *Controller) ConfigureOrdinaryInterruptedRetryPolicy(ctx context.Context, policy *OrdinaryInterruptedRetryPolicy) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var owned OrdinaryInterruptedRetryPolicy
	if policy != nil {
		if err := policy.Validate(); err != nil {
			return err
		}
		if err := contracts.Decode(bytes.NewReader(encoded(policy)), &owned); err != nil {
			return err
		}
	}
	if owned.MemoryIsolation != nil {
		tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			return err
		}
		defer tx.Rollback()
		resources, err := c.policy(tx)
		if err != nil {
			return err
		}
		for _, id := range owned.MemoryIsolation.ProfileIDs {
			approved := false
			for _, profile := range resources.Profiles {
				if profile.ID == id && profile.Allocation.Exclusive {
					approved = true
				}
			}
			if !approved {
				return errors.New("ordinary interrupted retry isolation requires an approved exclusive profile")
			}
		}
	}
	digest, err := contracts.Digest(owned)
	if err != nil {
		return err
	}
	approval := &ordinaryInterruptedRetryApproval{Policy: owned, Digest: digest}
	if !c.ordinaryRetryApproval.CompareAndSwap(nil, approval) {
		return errors.New("ordinary interrupted retry approval is startup-only and already configured")
	}
	return nil
}

type ordinaryRetryStandingContext struct {
	ServiceID, ConfigurationDigest string
}

type ordinaryInterruptedRetryDecision struct {
	SourceAssignment string
	PolicyDigest     string
	AttemptLimit     int
	Isolated         bool
	ProfileIDs       []string
}

// This metadata-only decision is not a reservation. The caller must keep the
// same transaction through normal placement, owner/charge creation and receipt.
// Returning a blocker never clears the original stored interruption reason.
func (c *Controller) ordinaryInterruptedRetry(tx *sql.Tx, run string, ref contracts.UnitRef) (*ordinaryInterruptedRetryDecision, string, error) {
	blocked := func(reason string) (*ordinaryInterruptedRetryDecision, string, error) {
		return nil, "ordinary interrupted retry: " + reason, nil
	}
	var attempts int
	var reason string
	err := tx.QueryRow("SELECT attempts,reason FROM unit_attempts WHERE run_id=? AND unit_id=?", run, ref.UnitID).Scan(&attempts, &reason)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	if reason != ordinaryInterruptedReason {
		return nil, "", nil
	}
	approval := c.ordinaryRetryApproval.Load()
	if approval == nil || !approval.Policy.Enabled {
		return blocked("standing policy disabled")
	}
	var protected int
	if err = tx.QueryRow(`SELECT
	 (SELECT count(*) FROM owners WHERE run_id=? AND unit_id=?) +
	 (SELECT count(*) FROM acceptances WHERE run_id=? AND unit_id=?) +
	 (SELECT count(*) FROM candidates WHERE run_id=? AND unit_id=?)`, run, ref.UnitID, run, ref.UnitID, run, ref.UnitID).Scan(&protected); err != nil {
		return nil, "", err
	}
	if protected != 0 {
		return blocked("outstanding owner or retained result")
	}
	var source, service, configuration, status, failure, kind string
	var manifest, final []byte
	var refunded int
	// Missing charge metadata on the newest non-refunded member fails closed;
	// it must not cause selection of an older, more convenient interruption.
	// The exact managed owner is the finite admission key plus its normalized
	// unique bundle digest. BundleID lives in the owner manifest, not a column.
	err = tx.QueryRow(`SELECT m.assignment_id,a.manifest,a.final,coalesce(charge.refunded,-1),
	 coalesce(s.standing_service,''),coalesce(s.standing_config_digest,''),
	 coalesce(s.terminal_status,''),coalesce(s.notebook_failure_reason,''),coalesce(s.provider_kind,'')
	 FROM members m JOIN assignments a ON a.id=m.assignment_id
	 LEFT JOIN assignment_unit_charges charge ON charge.assignment_id=m.assignment_id AND charge.unit_id=m.unit_id AND charge.run_id=m.run_id
	 LEFT JOIN finite_members fm ON fm.assignment_id=a.id
	 LEFT JOIN finite_exports e ON e.revision=fm.export_revision AND e.admission_kind='kaggle_cpu4'
	 LEFT JOIN managed_sessions s ON s.id=e.admission_key AND s.bundle_digest=e.digest
	 WHERE m.run_id=? AND m.unit_id=? AND coalesce(charge.refunded,0)=0
	 ORDER BY m.rowid DESC LIMIT 1`, run, ref.UnitID).Scan(&source, &manifest, &final, &refunded, &service, &configuration, &status, &failure, &kind)
	if errors.Is(err, sql.ErrNoRows) {
		return blocked("original interrupted charge unavailable")
	}
	if err != nil {
		return nil, "", err
	}
	if refunded != 0 || final == nil || kind != fixedCPUPlannedKind || service == "" || configuration == "" {
		return blocked("genuine original managed FINAL and charge required")
	}
	var assignment contracts.Assignment
	var report contracts.FinalReport
	if err = json.Unmarshal(manifest, &assignment); err != nil {
		return nil, "", err
	}
	if err = json.Unmarshal(final, &report); err != nil {
		return nil, "", err
	}
	matched := false
	for _, original := range assignment.Units {
		if original == ref {
			matched = true
		}
	}
	if !matched || assignment.RunID != run || assignment.AssignmentID != source || assignment.Runtime != c.cfg.Runtime || report.AssignmentID != source || report.WorkerID != assignment.WorkerID || report.SessionID != assignment.SessionID || !contains(report.Interrupted, ref.UnitID) {
		return blocked("latest charged attempt is not this unchanged interrupted unit")
	}
	var definition []byte
	var spec string
	if err = tx.QueryRow("SELECT d.spec,d.definition FROM run_units u JOIN definitions d ON d.unit_id=u.unit_id WHERE u.run_id=? AND u.unit_id=?", run, ref.UnitID).Scan(&spec, &definition); err != nil {
		return nil, "", err
	}
	var unit contracts.Unit
	if err = json.Unmarshal(definition, &unit); err != nil {
		return nil, "", err
	}
	if spec != ref.SpecDigest || unit.SpecDigest != ref.SpecDigest || unit.Runtime != c.cfg.Runtime || unit.Validator != c.cfg.Validator {
		return blocked("current immutable unit contract does not match")
	}
	var typed int
	if err = tx.QueryRow("SELECT count(*) FROM resource_failures WHERE assignment_id=? AND unit_id=?", source, ref.UnitID).Scan(&typed); err != nil {
		return nil, "", err
	}
	if typed != 0 {
		return blocked("typed resource recovery remains separate")
	}
	var scope *OrdinaryInterruptedRetryScope
	for i := range approval.Policy.Scopes {
		candidate := &approval.Policy.Scopes[i]
		if candidate.ServiceID == service && candidate.ConfigurationDigest == configuration && (len(candidate.RunIDs) == 0 || contains(candidate.RunIDs, run)) {
			scope = candidate
			break
		}
	}
	if scope == nil {
		return blocked("original standing source is outside approved scope")
	}
	currentLimit, err := c.unitRetryLimit(tx, run, ref.UnitID)
	if err != nil {
		return nil, "", err
	}
	limit := min(scope.MaxTotalAttempts, currentLimit)
	var base int
	err = tx.QueryRow("SELECT original_base FROM ordinary_retry_original_bases WHERE run_id=? AND unit_id=?", run, ref.UnitID).Scan(&base)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, "", err
	}
	if base > 0 {
		// Existing explicit extras remain rights, but this policy grants none.
		pinnedLimit, err := checkedAttemptLimit(base, currentLimit-c.cfg.MaxAttempts)
		if err != nil {
			return nil, "", err
		}
		limit = min(limit, pinnedLimit)
	}
	if attempts >= limit {
		return blocked("existing total attempt allowance exhausted")
	}
	decision := &ordinaryInterruptedRetryDecision{SourceAssignment: source, PolicyDigest: approval.Digest, AttemptLimit: limit}
	if isolation := approval.Policy.MemoryIsolation; isolation != nil {
		// Unspecified is a safe error projection, not affirmative non-memory
		// evidence. ERROR without reported-memory classification follows the
		// explicit unknown policy; COMPLETE/cancellation retain ordinary fit.
		known := status == string(kaggle.TerminalComplete) || status == string(kaggle.TerminalCancelAcknowledged) || status == string(kaggle.TerminalError) && failure == string(kaggle.NotebookFailureReportedMemory)
		if !known && isolation.UnknownClassification != "isolate" {
			return blocked("waiting for original notebook classification")
		}
		decision.Isolated = !known || status == string(kaggle.TerminalError) && failure == string(kaggle.NotebookFailureReportedMemory)
		if decision.Isolated {
			var seals int
			if err = tx.QueryRow("SELECT count(*) FROM ordinary_interrupted_retry_seals WHERE run_id=? AND unit_id=? AND isolated=1", run, ref.UnitID).Scan(&seals); err != nil {
				return nil, "", err
			}
			if seals >= isolation.MaxIsolatedSealsPerUnit {
				return blocked("approved isolated seal cap exhausted")
			}
			decision.ProfileIDs = isolation.ProfileIDs
		}
	}
	return decision, "", nil
}

func (d *ordinaryInterruptedRetryDecision) permitsProfile(profile contracts.ResourceProfile) bool {
	return d == nil || !d.Isolated || profile.Allocation.Exclusive && contains(d.ProfileIDs, profile.ID)
}

// Inspection distinguishes a missing approved placement from temporary usage.
// Actual host usage/capability/controller-spool admission still belongs to the
// fresh reservation; this static check does not reserve resources or open bytes.
func (c *Controller) ordinaryRetryPlanningFit(tx *sql.Tx, approved []string, retry *ordinaryInterruptedRetryDecision) (bool, error) {
	provisioned, host, _, err := c.fixedCPUConfig(tx)
	if errors.Is(err, ErrFiniteUnavailable) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	policy, err := c.policy(tx)
	if err != nil {
		return false, err
	}
	for _, profile := range policy.Profiles {
		if !contains(approved, profile.ID) || !retry.permitsProfile(profile) {
			continue
		}
		required, err := host.Baseline.Add(profile.Allocation.Resources)
		if err != nil {
			return false, err
		}
		if required.Fits(host.Limits) && required.Fits(provisioned.Capacity) {
			return true, nil
		}
	}
	return false, nil
}

// Pin only a proven first-ever issuance. A refunded attempts=0 row or even one
// historical member/charge is not evidence of first issuance. This metadata does
// not alter ordinary/native scheduling or reinterpret legacy unknown bases.
func (c *Controller) recordOrdinaryRetryOriginalBase(tx *sql.Tx, run, unit string) error {
	_, err := tx.Exec(`INSERT INTO ordinary_retry_original_bases(run_id,unit_id,original_base)
	 SELECT ?,?,? WHERE NOT EXISTS(SELECT 1 FROM members WHERE run_id=? AND unit_id=?)
	 AND NOT EXISTS(SELECT 1 FROM assignment_unit_charges WHERE run_id=? AND unit_id=?)
	 AND NOT EXISTS(SELECT 1 FROM unit_attempts WHERE run_id=? AND unit_id=?)
	 ON CONFLICT(run_id,unit_id) DO NOTHING`, run, unit, c.cfg.MaxAttempts, run, unit, run, unit, run, unit)
	return err
}

func recordOrdinaryInterruptedRetrySeal(tx *sql.Tx, a contracts.Assignment, unit string, decision *ordinaryInterruptedRetryDecision, target ordinaryRetryStandingContext) error {
	if decision == nil {
		return nil
	}
	_, err := tx.Exec(`INSERT INTO ordinary_interrupted_retry_seals(destination_assignment,run_id,unit_id,source_assignment,policy_digest,attempt_limit,isolated,target_service,target_configuration_digest)
	 VALUES(?,?,?,?,?,?,?,?,?)`, a.AssignmentID, a.RunID, unit, decision.SourceAssignment, decision.PolicyDigest, decision.AttemptLimit, decision.Isolated, target.ServiceID, target.ConfigurationDigest)
	return err
}

// A genuine no-start refund releases the charge, not the standing policy or its
// isolated-seal cap. Restore the blocker on a C destination even when approval
// is now absent. Do not rewrite FINAL or borrow another attempt's resource cause.
func restoreOrdinaryInterruptedRetryBlocker(tx *sql.Tx, a contracts.Assignment, report contracts.FinalReport) error {
	for _, unit := range report.NeverStarted {
		if err := restoreOrdinaryInterruptedRetryUnitBlocker(tx, a.AssignmentID, a.RunID, unit); err != nil {
			return err
		}
	}
	return nil
}

// Shared by FINAL, exact clean refusal and positive pre-submit retirement.
// A receipt-free ordinary/overlap refund is unchanged. Never re-arm a C seal
// allowance or erase a separate typed resource cause.
func restoreOrdinaryInterruptedRetryUnitBlocker(tx *sql.Tx, assignment, run, unit string) error {
	_, err := tx.Exec(`UPDATE unit_attempts SET reason=? WHERE run_id=? AND unit_id=?
	 AND ?=(SELECT assignment_id FROM members WHERE run_id=? AND unit_id=? ORDER BY rowid DESC LIMIT 1)
	 AND EXISTS(SELECT 1 FROM ordinary_interrupted_retry_seals WHERE destination_assignment=? AND unit_id=?)
	 AND NOT EXISTS(SELECT 1 FROM resource_failures WHERE assignment_id=? AND unit_id=?)`, ordinaryInterruptedReason, run, unit, assignment, run, unit, assignment, unit, assignment, unit)
	return err
}

const ordinaryInterruptedRetrySchema = `
CREATE INDEX IF NOT EXISTS ordinary_retry_members_unit ON members(run_id,unit_id);
CREATE INDEX IF NOT EXISTS ordinary_retry_charges_unit ON assignment_unit_charges(run_id,unit_id);
CREATE TABLE IF NOT EXISTS ordinary_retry_original_bases(
 run_id TEXT NOT NULL,unit_id TEXT NOT NULL,original_base INTEGER NOT NULL CHECK(original_base>0),
 PRIMARY KEY(run_id,unit_id),FOREIGN KEY(run_id,unit_id) REFERENCES run_units(run_id,unit_id));
CREATE TABLE IF NOT EXISTS ordinary_interrupted_retry_seals(
 destination_assignment TEXT NOT NULL REFERENCES assignments(id),run_id TEXT NOT NULL,unit_id TEXT NOT NULL,
 source_assignment TEXT NOT NULL REFERENCES assignments(id),policy_digest TEXT NOT NULL,
 attempt_limit INTEGER NOT NULL CHECK(attempt_limit>0),isolated INTEGER NOT NULL CHECK(isolated IN(0,1)),
 target_service TEXT NOT NULL,target_configuration_digest TEXT NOT NULL,
 PRIMARY KEY(destination_assignment,unit_id),FOREIGN KEY(destination_assignment,unit_id) REFERENCES members(assignment_id,unit_id),
 FOREIGN KEY(run_id,unit_id) REFERENCES run_units(run_id,unit_id));
CREATE INDEX IF NOT EXISTS ordinary_retry_isolated_seals ON ordinary_interrupted_retry_seals(run_id,unit_id,isolated);
`
