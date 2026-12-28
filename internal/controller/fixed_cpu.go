package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"time"
)

// KaggleCPUPlanRequest deliberately has no observed host, registration, runtime
// choice or argv. All execution identities derive from its single managed owner.
type KaggleCPUPlanRequest = contracts.KaggleCPUPlanRequest

// ConfigureKaggleCPUPlanning is local current-instance approval over existing
// policy budget templates and verified catalog bytes. Capacity is provisioned
// profile authority, never written to host_observations or registration tables.
func (c *Controller) ConfigureKaggleCPUPlanning(ctx context.Context, profile contracts.KaggleCPUProfile, templateHost string, runtimes []contracts.FiniteRuntimeRef) error {
	if e := profile.Validate(); e != nil {
		return e
	}
	if len(runtimes) > contracts.MaxFiniteMembers {
		return fmt.Errorf("%w: runtime bound", ErrFiniteInvalid)
	}
	tx, e := c.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	p, e := c.policy(tx)
	if e != nil {
		return e
	}
	h, ok := approvalForHost(p, templateHost)
	if !ok || h.WorkerID != "" || !h.Limits.Fits(profile.Capacity) {
		return fmt.Errorf("%w: explicit unobserved budget template required within capacity", ErrFiniteInvalid)
	}
	seen := map[string]bool{}
	for _, ref := range runtimes {
		if e = ref.Validate(); e != nil {
			return e
		}
		if ref.Runtime != c.cfg.Runtime || ref.GOOS != "linux" || ref.GOARCH != profile.GOARCH || ref.ISABaseline != profile.ISABaseline {
			return fmt.Errorf("%w: Linux runtime/profile target", ErrFiniteInvalid)
		}
		if seen[ref.Runtime] {
			return fmt.Errorf("%w: ambiguous approved runtime", ErrFiniteInvalid)
		}
		seen[ref.Runtime] = true
		for _, a := range append([]contracts.Artifact{ref.Executable}, ref.Support...) {
			if e = artifactExists(tx, a); e != nil {
				return e
			}
		}
	}
	if len(encoded(runtimes)) > contracts.MaxMetadataBytes {
		return fmt.Errorf("%w: runtime metadata bound", ErrFiniteInvalid)
	}
	_, e = tx.Exec("INSERT INTO fixed_cpu_config VALUES(1,?,?,?,?) ON CONFLICT(id) DO UPDATE SET instance=excluded.instance,profile=excluded.profile,template_host=excluded.template_host,runtimes=excluded.runtimes", c.instance, encoded(profile), templateHost, encoded(runtimes))
	if e != nil {
		return e
	}
	return tx.Commit()
}
func (c *Controller) fixedCPUConfig(tx *sql.Tx) (contracts.KaggleCPUProfile, contracts.HostApproval, []contracts.FiniteRuntimeRef, error) {
	var profile contracts.KaggleCPUProfile
	var h contracts.HostApproval
	var runtimes []contracts.FiniteRuntimeRef
	var pb, rb []byte
	var host string
	e := tx.QueryRow("SELECT profile,template_host,runtimes FROM fixed_cpu_config WHERE id=1 AND instance=?", c.instance).Scan(&pb, &host, &rb)
	if errors.Is(e, sql.ErrNoRows) {
		return profile, h, nil, fmt.Errorf("%w: fixed CPU planning not locally configured", ErrFiniteUnavailable)
	}
	if e != nil {
		return profile, h, nil, e
	}
	if e = contracts.Decode(bytes.NewReader(pb), &profile); e != nil {
		return profile, h, nil, e
	}
	if e = contracts.Decode(bytes.NewReader(rb), &runtimes); e != nil {
		return profile, h, nil, e
	}
	p, e := c.policy(tx)
	if e != nil {
		return profile, h, nil, e
	}
	var ok bool
	h, ok = approvalForHost(p, host)
	if !ok || h.WorkerID != "" || !h.Limits.Fits(profile.Capacity) || len(runtimes) != 1 {
		return profile, h, nil, fmt.Errorf("%w: current explicit CPU budget/runtime approval missing", ErrFiniteUnavailable)
	}
	return profile, h, runtimes, nil
}

// KaggleCPUPlanExpiredError denotes only an actual fresh CPU start-cutoff
// expiry. Callers may recognize the direct type, never a mixed error tree.
// Existing request replay remains the sole authority for already issued rights.
type KaggleCPUPlanExpiredError struct{ cause error }

func (e *KaggleCPUPlanExpiredError) Error() string { return "fixed CPU plan start bound expired" }
func (e *KaggleCPUPlanExpiredError) Unwrap() error { return e.cause }

// Static fresh authority checks precede waitable capacity/selection outcomes.
// Expiry is checked separately, after every hard static constraint.
func (c *Controller) kaggleCPUPlanAuthority(tx *sql.Tx, cfg ManagedConfig, request KaggleCPUPlanRequest, now time.Time) (contracts.KaggleCPUProfile, contracts.HostApproval, []contracts.FiniteRuntimeRef, contracts.ResourcePolicy, error) {
	r := request.FiniteRequest()
	profile, h, runtimes, err := c.fixedCPUConfig(tx)
	var policy contracts.ResourcePolicy
	if err != nil {
		return profile, h, runtimes, policy, err
	}
	if r.MemberLimit > h.MaxAssignments || cfg.WorkersPerSession > h.MaxAssignments {
		return profile, h, runtimes, policy, fmt.Errorf("%w: fixed group process/member bound", ErrFiniteInvalid)
	}
	policy, err = c.policy(tx)
	if err != nil {
		return profile, h, runtimes, policy, err
	}
	if _, collision := approvalForHost(policy, r.HostID); collision || c.allowedWorker(r.WorkerID) {
		return profile, h, runtimes, policy, fmt.Errorf("%w: group identity collides with native identity", ErrFiniteInvalid)
	}
	if request.ExecutionClocksOmitted() != (profile.MaxSessionSeconds == 0) {
		return profile, h, runtimes, policy, fmt.Errorf("%w: fixed CPU request/profile clock mode mismatch", ErrFiniteInvalid)
	}
	if !request.ExecutionClocksOmitted() && r.HandoffDeadline.After(now.Add(time.Duration(profile.MaxSessionSeconds)*time.Second)) {
		return profile, h, runtimes, policy, fmt.Errorf("%w: original fixed session time bounds", ErrFiniteInvalid)
	}
	return profile, h, runtimes, policy, nil
}

func kaggleCPUPlanIdentityAvailable(tx *sql.Tx, r contracts.FiniteExportRequest, id string) error {
	var conflicts int
	for _, check := range []struct {
		query string
		args  []any
	}{
		{"SELECT count(*) FROM finite_exports WHERE bundle_id=?", []any{r.BundleID}},
		{"SELECT count(*) FROM managed_sessions WHERE id=?", []any{id}},
		{"SELECT count(*) FROM host_bindings WHERE host_id=? OR worker_id=?", []any{r.HostID, r.WorkerID}},
	} {
		if err := tx.QueryRow(check.query, check.args...).Scan(&conflicts); err != nil {
			return err
		}
		if conflicts != 0 {
			return fmt.Errorf("%w: existing fixed CPU identity requires original request replay", ErrFiniteInvalid)
		}
	}
	return nil
}

// ValidateKaggleCPUPlanSetup checks metadata/catalog authority only. It does not
// issue/adopt an owner, inspect payloads, select work or reserve capacity. A
// direct expiry may be treated as idle only after these other checks succeed.
func (c *Controller) ValidateKaggleCPUPlanSetup(ctx context.Context, cfg ManagedConfig, request KaggleCPUPlanRequest, agent contracts.Artifact, deploymentBudgetBytes int64) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	if err := request.Validate(); err != nil {
		return err
	}
	if err := agent.Validate(); err != nil {
		return err
	}
	if agent.Size < 1 || deploymentBudgetBytes < 1 {
		return fmt.Errorf("%w: explicit agent and deployment storage required", ErrFiniteInvalid)
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = artifactExists(tx, agent); err != nil {
		return err
	}
	owner, err := managedLoad(tx, request.Identity().OwnerID)
	var h contracts.HostApproval
	now := time.Now().UTC()
	fresh := errors.Is(err, sql.ErrNoRows)
	if fresh {
		_, h, _, _, err = c.kaggleCPUPlanAuthority(tx, cfg, request, now)
		if err != nil {
			return err
		}
		if err = kaggleCPUPlanIdentityAvailable(tx, request.FiniteRequest(), request.Identity().OwnerID); err != nil {
			return err
		}
	} else {
		if err != nil {
			return err
		}
		if owner.ProviderKind != fixedCPUPlannedKind || owner.BundleID != request.BundleID {
			return fmt.Errorf("%w: existing CPU owner binding", ErrFiniteInvalid)
		}
		var body []byte
		if err = tx.QueryRow("SELECT manifest FROM finite_exports WHERE bundle_id=?", owner.BundleID).Scan(&body); err != nil {
			return err
		}
		var envelope contracts.FiniteBundleEnvelope
		if err = contracts.Decode(bytes.NewReader(body), &envelope); err != nil {
			return err
		}
		plan := kaggle.StagePlan{Key: owner.StageKey, Bundle: envelope, WorkersPerSession: owner.WorkersPerSession}
		if err = kaggle.ValidateCPUStagePlan(plan); err != nil {
			return err
		}
		if envelope.BundleDigest != owner.BundleDigest || envelope.Bundle.KaggleCPU.OwnerID != owner.ID {
			return fmt.Errorf("%w: original CPU bundle binding", ErrFiniteInvalid)
		}
		h = envelope.Bundle.Members[0].Work.Budget.Approval
		if request.MemberLimit > h.MaxAssignments || cfg.WorkersPerSession > h.MaxAssignments {
			return fmt.Errorf("%w: original CPU process/member bound", ErrFiniteInvalid)
		}
	}
	if (fresh || owner.PreparedSource == nil) && deploymentBudgetBytes < agent.Size {
		return fmt.Errorf("%w: deployment storage cannot hold approved agent", ErrFiniteInvalid)
	}
	if deploymentBudgetBytes > h.Baseline.SpoolBytes {
		return fmt.Errorf("%w: deployment exceeds original CPU baseline storage", ErrFiniteInvalid)
	}
	if fresh && !request.ExecutionClocksOmitted() && !request.StopNewUnitsAt.After(now) {
		return &KaggleCPUPlanExpiredError{cause: ErrFiniteInvalid}
	}
	return nil
}

func (c *Controller) CreateKaggleCPUSession(ctx context.Context, cfg ManagedConfig, request KaggleCPUPlanRequest) (ManagedSession, error) {
	var owner ManagedSession
	if e := cfg.Validate(); e != nil {
		return owner, e
	}
	if e := request.Validate(); e != nil {
		return owner, e
	}
	input := struct {
		Request           KaggleCPUPlanRequest
		WorkersPerSession int
	}{request, cfg.WorkersPerSession}
	// Hold admission through the cache transaction commit. Cache hits retain
	// original rights even when closed; only a fresh seal callback is refused.
	c.managedMu.Lock()
	defer c.managedMu.Unlock()
	body, e := c.mutate(ctx, "managed-kaggle-cpu4", request.RequestID, input, func(tx *sql.Tx) (any, error) {
		return c.createKaggleCPUSessionTx(tx, cfg, request, time.Now().UTC())
	})
	if e != nil {
		return owner, e
	}
	e = contracts.Decode(bytes.NewReader(body), &owner)
	return owner, e
}

// Shared finite sealing transaction. Callers own request-cache identity and the
// single transaction; this helper performs no provider or payload IO.
func (c *Controller) createKaggleCPUSessionTx(tx *sql.Tx, cfg ManagedConfig, request KaggleCPUPlanRequest, now time.Time) (ManagedSession, error) {
	return c.createStandingKaggleCPUSessionTx(tx, cfg, request, now, ordinaryRetryStandingContext{})
}

func (c *Controller) createStandingKaggleCPUSessionTx(tx *sql.Tx, cfg ManagedConfig, request KaggleCPUPlanRequest, now time.Time, standing ordinaryRetryStandingContext) (ManagedSession, error) {
	// Both direct and standing callers hold managedMu through COMMIT.
	if c.managedClosed {
		return ManagedSession{}, ErrManagedUnavailable
	}
	r := request.FiniteRequest()
	id := request.Identity().OwnerID
	profile, h, runtimes, policy, e := c.kaggleCPUPlanAuthority(tx, cfg, request, now)
	if e != nil {
		return ManagedSession{}, e
	}
	if e = kaggleCPUPlanIdentityAvailable(tx, r, id); e != nil {
		return ManagedSession{}, e
	}
	if !request.ExecutionClocksOmitted() && !r.StopNewUnitsAt.After(now) {
		return ManagedSession{}, &KaggleCPUPlanExpiredError{cause: ErrFiniteInvalid}
	}
	retryAt, e := kaggleCPUCapacityRetryAt(tx)
	if e != nil {
		return ManagedSession{}, e
	}
	if now.Before(retryAt) {
		return ManagedSession{}, ErrManagedUnavailable
	}
	var held int
	if e = tx.QueryRow("SELECT count(*) FROM managed_sessions WHERE slot_held=1 AND provider_kind='kaggle_cpu4_planned'").Scan(&held); e != nil {
		return ManagedSession{}, e
	}
	if held >= cfg.MaxSessions {
		return ManagedSession{}, ErrManagedUnavailable
	}
	session := contracts.KaggleCPUSession{Profile: profile, OwnerID: id, IssuedAt: now}
	h.HostID = r.HostID
	h.WorkerID = r.WorkerID
	// The ordinary allocation FK uses this existing immutable identity map.
	// This is budget-domain binding, NOT registration/inventory/authentication.
	if _, e = tx.Exec("INSERT INTO host_bindings(host_id,worker_id) VALUES(?,?)", h.HostID, h.WorkerID); e != nil {
		return ManagedSession{}, e
	}
	budget := contracts.HostBudget{SchemaVersion: contracts.Version, PolicyRevision: policy.Revision, Approval: h, Profiles: policy.Profiles}
	admission := &fixedCPUAdmission{Session: session, Budget: budget, MaxUnitsPerAssignment: cfg.MaxUnitsPerAssignment, Standing: standing}
	inserted, e := tx.Exec("INSERT INTO finite_exports(bundle_id,worker_id,session_id,admission_key,admission_kind,manifest) VALUES(?,?,?,?,?,?)", r.BundleID, r.WorkerID, r.SessionID, id, fixedCPUKind, []byte("{}"))
	if e != nil {
		return ManagedSession{}, e
	}
	revision, e := inserted.LastInsertId()
	if e != nil {
		return ManagedSession{}, e
	}
	bundle := contracts.FiniteBundle{SchemaVersion: contracts.Version, BundleID: r.BundleID, WorkerID: r.WorkerID, SessionID: r.SessionID, HostID: r.HostID, ExportRevision: revision, RuntimeRefs: runtimes, KaggleCPU: &session}
	bounds := &reservationBounds{r.StopNewUnitsAt, r.TerminateAt, r.HandoffDeadline}
	seen := map[int64]bool{}
	for scanned := 0; scanned < contracts.MaxUnits && len(bundle.Members) < r.MemberLimit; scanned++ {
		work, e := c.reserveReadyAssignment(tx, reservationInventory{Worker: r.WorkerID, Session: r.SessionID, Key: fmt.Sprintf("finite:%s:%d:%d", r.BundleID, revision, len(bundle.Members)), Bounds: bounds, Fixed: admission})
		if e != nil {
			return ManagedSession{}, e
		}
		if work.Assignment == nil {
			cursor := c.readyCursor[r.WorkerID]
			if cursor == 0 || seen[cursor] {
				break
			}
			seen[cursor] = true
			continue
		}
		seen = map[int64]bool{}
		digest, e := contracts.Digest(*work.Assignment)
		if e != nil {
			return ManagedSession{}, e
		}
		if _, e = tx.Exec("INSERT INTO finite_members VALUES(?,?,?)", work.Assignment.AssignmentID, revision, digest); e != nil {
			return ManagedSession{}, e
		}
		if _, e = tx.Exec("INSERT INTO finite_member_ack(assignment_id) VALUES(?)", work.Assignment.AssignmentID); e != nil {
			return ManagedSession{}, e
		}
		bundle.Members = append(bundle.Members, contracts.FiniteMember{Work: work, AssignmentDigest: digest})
		admission.MembersReserved = len(bundle.Members)
		if admission.SealedIsolated {
			break
		}
	}
	if len(bundle.Members) == 0 {
		return ManagedSession{}, ErrFiniteUnavailable
	}
	envelope, e := c.completeFiniteBundle(tx, bundle, &budget, r.StopNewUnitsAt, policy, revision)
	if e != nil {
		return ManagedSession{}, e
	}
	owner := ManagedSession{ID: id, BundleID: r.BundleID, BundleDigest: envelope.BundleDigest, ProviderKind: fixedCPUPlannedKind, StageKey: id + "-input", SubmissionKey: id + "-execution", WorkersPerSession: cfg.WorkersPerSession, Phase: ManagedSealed, SlotHeld: true, NextDue: now}
	if e = managedInsert(tx, owner); e != nil {
		return ManagedSession{}, e
	}
	return owner, nil
}
