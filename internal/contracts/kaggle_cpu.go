package contracts

import (
	"errors"
	"math"
	"time"
)

// KaggleCPUProfile is an operator-provisioned session capacity authority, NOT
// machine inventory, cgroup observation, hard-quota proof or GPU permission.
// Only CPU capacity is supplied by the released four-core contract. Every other
// limit must be configured/qualified upfront; none has an inferred default.
type KaggleCPUProfile struct {
	SchemaVersion     int            `json:"schema_version"`
	ID                string         `json:"id"`
	Revision          int64          `json:"revision"`
	Capacity          ResourceVector `json:"capacity"`
	MaxSessionSeconds int64          `json:"max_session_seconds,omitzero"`
	GOARCH            string         `json:"goarch"`
	ISABaseline       string         `json:"isa_baseline"`
}

// KaggleCPUSession is sealed with the bundle's existing worker/session/host IDs.
// IssuedAt anchors legacy finite windows. With an omitted profile lifetime it
// remains issuance identity metadata, never an implicit execution cutoff.
type KaggleCPUSession struct {
	Profile  KaggleCPUProfile `json:"profile"`
	OwnerID  string           `json:"owner_id"`
	IssuedAt time.Time        `json:"issued_at"`
}

// KaggleCPUPlanRequest selects only ready work and original finite bounds.
// Environment, runtime, managed limits and execution identity are server-owned.
type KaggleCPUPlanRequest struct {
	SchemaVersion   int       `json:"schema_version"`
	RequestID       string    `json:"request_id"`
	BundleID        string    `json:"bundle_id"`
	MemberLimit     int       `json:"member_limit"`
	StopNewUnitsAt  time.Time `json:"stop_new_units_at,omitzero"`
	TerminateAt     time.Time `json:"terminate_at,omitzero"`
	HandoffDeadline time.Time `json:"handoff_deadline,omitzero"`
}

// KaggleCPUIdentity is the one deterministic managed-group identity rule. It is
// shared by sealing and reply validation, not supplied as a planning choice.
type KaggleCPUIdentity struct{ OwnerID, WorkerID, SessionID, HostID string }

func (r KaggleCPUPlanRequest) Identity() KaggleCPUIdentity {
	owner := "managed-" + Hash([]byte(r.BundleID))
	return KaggleCPUIdentity{OwnerID: owner, WorkerID: owner + "-worker", SessionID: owner + "-session", HostID: owner + "-host"}
}
func (r KaggleCPUPlanRequest) FiniteRequest() FiniteExportRequest {
	identity := r.Identity()
	return FiniteExportRequest{SchemaVersion: r.SchemaVersion, RequestID: r.RequestID, BundleID: r.BundleID, WorkerID: identity.WorkerID, SessionID: identity.SessionID, HostID: identity.HostID, MemberLimit: r.MemberLimit, StopNewUnitsAt: r.StopNewUnitsAt, TerminateAt: r.TerminateAt, HandoffDeadline: r.HandoffDeadline}
}
func (r KaggleCPUPlanRequest) Validate() error { return r.FiniteRequest().validate(true) }

func (p KaggleCPUProfile) Validate() error {
	if version(p.SchemaVersion) != nil || !id(p.ID) || p.Revision < 1 || p.Capacity.Validate() != nil || p.Capacity.CPUMilli != 4000 || p.Capacity.MemoryBytes <= 0 || p.Capacity.SpoolBytes <= 0 || p.MaxSessionSeconds < 0 || p.MaxSessionSeconds > math.MaxInt64/int64(time.Second) {
		return errors.New("invalid prequalified Kaggle CPU profile")
	}
	// The first released cross-compiled numerical/agent target is explicit. Other
	// architectures/accelerators need a distinct qualification, not a fallback.
	if p.GOARCH != "amd64" || p.ISABaseline != "v1" {
		return errors.New("unsupported Kaggle CPU runtime target")
	}
	return finiteMetadata(p)
}
func (s KaggleCPUSession) Validate() error {
	if e := s.Profile.Validate(); e != nil {
		return e
	}
	if !id(s.OwnerID) || s.IssuedAt.IsZero() {
		return errors.New("missing original Kaggle session issuance time")
	}
	return finiteMetadata(s)
}

// ValidateForBundle supplements (never replaces) FiniteBundle.Validate. It binds
// the fixed batch to provisioned rights without fabricating a HostObservation or
// worker registration. Per-unit/runtime/scientific identities stay unchanged.
func (s KaggleCPUSession) ValidateForBundle(b FiniteBundle) error {
	if e := s.Validate(); e != nil {
		return e
	}
	p := s.Profile
	if !id(b.WorkerID) || !id(b.SessionID) || !id(b.HostID) || len(b.Members) < 1 || len(b.Members) > MaxFiniteMembers || len(b.RuntimeRefs) == 0 || len(b.RuntimeRefs) > MaxFiniteMembers {
		return errors.New("invalid fixed Kaggle session membership")
	}
	var deadline time.Time
	if p.MaxSessionSeconds > 0 {
		deadline = s.IssuedAt.Add(time.Duration(p.MaxSessionSeconds) * time.Second)
	}
	first := b.Members[0].Work.Budget
	if first == nil {
		return errors.New("Kaggle session lacks issued HostBudget")
	}
	approval := first.Approval
	if approval.Limits.Validate() != nil || !approval.Limits.Fits(p.Capacity) || approval.Baseline.Validate() != nil || !approval.Baseline.Fits(approval.Limits) || approval.MaxAssignments < 1 || approval.MaxAssignments > MaxFiniteMembers || len(b.Members) > approval.MaxAssignments {
		return errors.New("Kaggle issued host bounds exceed environment capacity")
	}
	budgetDigest, e := Digest(*first)
	if e != nil {
		return e
	}
	used := approval.Baseline
	for _, member := range b.Members {
		w := member.Work
		if w.Assignment == nil || w.Budget == nil {
			return errors.New("Kaggle member lacks issued allocation/budget")
		}
		a := w.Assignment
		budget := w.Budget
		if e := a.Validate(); e != nil {
			return e
		}
		if e := a.Allocation.Validate(); e != nil {
			return e
		}
		if a.WorkerID != b.WorkerID || a.SessionID != b.SessionID || budget.SchemaVersion != Version || budget.PolicyRevision != a.PolicyRevision || budget.Approval.HostID != b.HostID || budget.Approval.WorkerID != b.WorkerID || budget.ControllerOverhead != (ResourceVector{}) || budget.OtherRetainedSpoolBytes != 0 {
			return errors.New("Kaggle issued budget differs from provisioned session profile")
		}
		actualBudget, e := Digest(*budget)
		if e != nil {
			return e
		}
		if actualBudget != budgetDigest {
			return errors.New("inconsistent Kaggle member issued budgets")
		}
		if a.ExecutionClocksOmitted() != (p.MaxSessionSeconds == 0) {
			return errors.New("Kaggle member execution clocks contradict its approved profile")
		}
		if !a.ExecutionClocksOmitted() && (a.StopNewUnitsAt.Before(s.IssuedAt) || a.HandoffDeadline.After(deadline)) {
			return errors.New("Kaggle member exceeds original session time bounds")
		}
		if a.Allocation.RequiresHardTreeMemory || a.Allocation.Exclusive && len(b.Members) > 1 {
			return errors.New("Kaggle batch requires unsupported enforcement/exclusivity")
		}
		for _, unit := range w.Units {
			if !SupportsCapabilities(unit.RequiredCapabilities, "linux", p.GOARCH, "unknown", a.Allocation) {
				return errors.New("unsupported required Kaggle CPU capability")
			}
		}
		used, e = used.Add(a.Allocation.Resources)
		if e != nil {
			return e
		}
	}
	if !used.Fits(approval.Limits) {
		return errors.New("fixed Kaggle batch exceeds provisioned aggregate capacity")
	}
	for _, ref := range b.RuntimeRefs {
		if ref.GOOS != "linux" || ref.GOARCH != p.GOARCH || ref.ISABaseline != p.ISABaseline {
			return errors.New("Kaggle runtime target differs from provisioned profile")
		}
	}
	return nil
}
