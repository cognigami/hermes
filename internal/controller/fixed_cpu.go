package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hermes/internal/contracts"
	"time"
)

// KaggleCPUPlanRequest deliberately has no observed host, registration, runtime
// choice or argv. All execution identities derive from its single managed owner.
type KaggleCPUPlanRequest struct {
	SchemaVersion   int       `json:"schema_version"`
	RequestID       string    `json:"request_id"`
	BundleID        string    `json:"bundle_id"`
	MemberLimit     int       `json:"member_limit"`
	StopNewUnitsAt  time.Time `json:"stop_new_units_at"`
	TerminateAt     time.Time `json:"terminate_at"`
	HandoffDeadline time.Time `json:"handoff_deadline"`
}

func (r KaggleCPUPlanRequest) finite(owner string) contracts.FiniteExportRequest {
	return contracts.FiniteExportRequest{SchemaVersion: r.SchemaVersion, RequestID: r.RequestID, BundleID: r.BundleID, WorkerID: owner + "-worker", SessionID: owner + "-session", HostID: owner + "-host", MemberLimit: r.MemberLimit, StopNewUnitsAt: r.StopNewUnitsAt, TerminateAt: r.TerminateAt, HandoffDeadline: r.HandoffDeadline}
}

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
func (c *Controller) CreateKaggleCPUSession(ctx context.Context, cfg ManagedConfig, request KaggleCPUPlanRequest) (ManagedSession, error) {
	var owner ManagedSession
	if e := cfg.Validate(); e != nil {
		return owner, e
	}
	id := "managed-" + contracts.Hash([]byte(request.BundleID))
	r := request.finite(id)
	if e := r.Validate(); e != nil {
		return owner, e
	}
	input := struct {
		Request           KaggleCPUPlanRequest
		WorkersPerSession int
	}{request, cfg.WorkersPerSession}
	body, e := c.mutate(ctx, "managed-kaggle-cpu4", request.RequestID, input, func(tx *sql.Tx) (any, error) {
		var held int
		if e := tx.QueryRow("SELECT count(*) FROM managed_sessions WHERE slot_held=1 AND provider_kind='kaggle_cpu4_planned'").Scan(&held); e != nil {
			return nil, e
		}
		if held >= cfg.MaxSessions {
			return nil, ErrManagedUnavailable
		}
		profile, h, runtimes, e := c.fixedCPUConfig(tx)
		if e != nil {
			return nil, e
		}
		if r.MemberLimit > h.MaxAssignments || cfg.WorkersPerSession > h.MaxAssignments {
			return nil, fmt.Errorf("%w: fixed group process/member bound", ErrFiniteInvalid)
		}
		policy, e := c.policy(tx)
		if e != nil {
			return nil, e
		}
		if _, collision := approvalForHost(policy, r.HostID); collision || c.allowedWorker(r.WorkerID) {
			return nil, fmt.Errorf("%w: group identity collides with native identity", ErrFiniteInvalid)
		}
		now := time.Now().UTC()
		session := contracts.KaggleCPUSession{Profile: profile, OwnerID: id, IssuedAt: now}
		if !r.StopNewUnitsAt.After(now) || r.HandoffDeadline.After(now.Add(time.Duration(profile.MaxSessionSeconds)*time.Second)) {
			return nil, fmt.Errorf("%w: original fixed session time bounds", ErrFiniteInvalid)
		}
		h.HostID = r.HostID
		h.WorkerID = r.WorkerID
		// The ordinary allocation FK uses this existing immutable identity map.
		// This is budget-domain binding, NOT registration/inventory/authentication.
		if _, e = tx.Exec("INSERT INTO host_bindings(host_id,worker_id) VALUES(?,?)", h.HostID, h.WorkerID); e != nil {
			return nil, e
		}
		budget := contracts.HostBudget{SchemaVersion: contracts.Version, PolicyRevision: policy.Revision, Approval: h, Profiles: policy.Profiles}
		admission := &fixedCPUAdmission{Session: session, Budget: budget}
		inserted, e := tx.Exec("INSERT INTO finite_exports(bundle_id,worker_id,session_id,admission_key,admission_kind,manifest) VALUES(?,?,?,?,?,?)", r.BundleID, r.WorkerID, r.SessionID, id, fixedCPUKind, []byte("{}"))
		if e != nil {
			return nil, e
		}
		revision, e := inserted.LastInsertId()
		if e != nil {
			return nil, e
		}
		bundle := contracts.FiniteBundle{SchemaVersion: contracts.Version, BundleID: r.BundleID, WorkerID: r.WorkerID, SessionID: r.SessionID, HostID: r.HostID, ExportRevision: revision, RuntimeRefs: runtimes, KaggleCPU: &session}
		bounds := &reservationBounds{r.StopNewUnitsAt, r.TerminateAt, r.HandoffDeadline}
		seen := map[int64]bool{}
		for scanned := 0; scanned < contracts.MaxUnits && len(bundle.Members) < r.MemberLimit; scanned++ {
			work, e := c.reserveReadyAssignment(tx, reservationInventory{Worker: r.WorkerID, Session: r.SessionID, Key: fmt.Sprintf("finite:%s:%d:%d", r.BundleID, revision, len(bundle.Members)), Bounds: bounds, Fixed: admission})
			if e != nil {
				return nil, e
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
				return nil, e
			}
			if _, e = tx.Exec("INSERT INTO finite_members VALUES(?,?,?)", work.Assignment.AssignmentID, revision, digest); e != nil {
				return nil, e
			}
			if _, e = tx.Exec("INSERT INTO finite_member_ack(assignment_id) VALUES(?)", work.Assignment.AssignmentID); e != nil {
				return nil, e
			}
			bundle.Members = append(bundle.Members, contracts.FiniteMember{Work: work, AssignmentDigest: digest})
		}
		if len(bundle.Members) == 0 {
			return nil, ErrFiniteUnavailable
		}
		envelope, e := c.completeFiniteBundle(tx, bundle, &budget, r.StopNewUnitsAt, policy, revision)
		if e != nil {
			return nil, e
		}
		owner := ManagedSession{ID: id, BundleID: r.BundleID, BundleDigest: envelope.BundleDigest, ProviderKind: fixedCPUPlannedKind, StageKey: id + "-input", SubmissionKey: id + "-execution", WorkersPerSession: cfg.WorkersPerSession, Phase: ManagedSealed, SlotHeld: true, NextDue: now}
		if e = managedInsert(tx, owner); e != nil {
			return nil, e
		}
		return owner, nil
	})
	if e != nil {
		return owner, e
	}
	e = contracts.Decode(bytes.NewReader(body), &owner)
	return owner, e
}
