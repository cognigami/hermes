package contracts_test

import (
	"encoding/json"
	"hermes/internal/contracts"
	"math"
	"strings"
	"testing"
	"time"
)

func kaggleFixture() (contracts.KaggleCPUSession, contracts.FiniteBundle) {
	b := finiteFixture().Bundle
	b.RuntimeRefs[0].GOOS = "linux"
	s := contracts.KaggleCPUSession{OwnerID: "fixed-group-owner", IssuedAt: b.Members[0].Work.Assignment.StopNewUnitsAt.Add(-time.Minute), Profile: contracts.KaggleCPUProfile{SchemaVersion: 1, ID: "approved-kaggle-cpu", Revision: 1, Capacity: contracts.ResourceVector{CPUMilli: 4000, MemoryBytes: 1 << 30, SpoolBytes: 128 << 20}, MaxSessionSeconds: 600, GOARCH: "amd64", ISABaseline: "v1"}}
	return s, b
}
func TestKaggleCPUPlanIdentityPreservesExistingExactBytes(t *testing.T) {
	r := contracts.KaggleCPUPlanRequest{SchemaVersion: 1, RequestID: "plan", BundleID: "abc", MemberLimit: 1, StopNewUnitsAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), TerminateAt: time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC), HandoffDeadline: time.Date(2026, 1, 1, 0, 2, 0, 0, time.UTC)}
	owner := "managed-ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	want := contracts.KaggleCPUIdentity{OwnerID: owner, WorkerID: owner + "-worker", SessionID: owner + "-session", HostID: owner + "-host"}
	if r.Identity() != want {
		t.Fatal("identity bytes changed", r.Identity())
	}
	if e := r.Validate(); e != nil {
		t.Fatal(e)
	}
	export := r.FiniteRequest()
	if export.WorkerID != want.WorkerID || export.SessionID != want.SessionID || export.HostID != want.HostID || export.RequestID != r.RequestID || export.BundleID != r.BundleID || export.MemberLimit != r.MemberLimit || !export.StopNewUnitsAt.Equal(r.StopNewUnitsAt) || !export.TerminateAt.Equal(r.TerminateAt) || !export.HandoffDeadline.Equal(r.HandoffDeadline) {
		t.Fatal("planning conversion changed scope/bounds", export)
	}
	r.RequestID = "retry"
	r.MemberLimit = 2
	r.HandoffDeadline = r.HandoffDeadline.Add(time.Minute)
	if r.Identity() != want {
		t.Fatal("nonidentity request fields remapped managed owner")
	}
}
func TestKaggleCPUPlanWireHasNoCallerApprovalOrRuntimeChoices(t *testing.T) {
	base := `{"schema_version":1,"request_id":"plan","bundle_id":"batch","member_limit":1,"stop_new_units_at":"2026-01-01T00:00:00Z","terminate_at":"2026-01-01T00:01:00Z","handoff_deadline":"2026-01-01T00:02:00Z"}`
	for _, field := range []string{"profile", "runtime", "argv", "worker_id", "host_id", "session_id", "managed_limits", "max_sessions", "workers_per_session", "policy"} {
		var r contracts.KaggleCPUPlanRequest
		body := strings.TrimSuffix(base, "}") + `,"` + field + `":{}}`
		if contracts.Decode(strings.NewReader(body), &r) == nil {
			t.Fatal("request overrode server-owned planning authority", field)
		}
	}
	var request contracts.KaggleCPUPlanRequest
	if e := contracts.Decode(strings.NewReader(base), &request); e != nil {
		t.Fatal(e)
	}
	if e := request.Validate(); e != nil {
		t.Fatal(e)
	}
	for _, kind := range []string{"version", "request", "path", "limit", "bounds"} {
		changed := request
		switch kind {
		case "version":
			changed.SchemaVersion = 2
		case "request":
			changed.RequestID = ""
		case "path":
			changed.BundleID = "../outside"
		case "limit":
			changed.MemberLimit = 0
		case "bounds":
			changed.HandoffDeadline = changed.TerminateAt
		}
		if changed.Validate() == nil {
			t.Fatal("invalid planning wire accepted", kind)
		}
	}
}

func TestKaggleCPUEnvironmentIsNotObservedOrDuplicatedApproval(t *testing.T) {
	s, b := kaggleFixture()
	if e := b.Validate(); e != nil {
		t.Fatal(e)
	}
	before, _ := contracts.Digest(b.Members[0].Work.Units[0])
	assignment, _ := contracts.Digest(*b.Members[0].Work.Assignment)
	if e := s.ValidateForBundle(b); e != nil {
		t.Fatal(e)
	}
	budget := b.Members[0].Work.Budget
	budget.Approval.Limits.CPUMilli = 2000
	budget.Approval.Baseline.CPUMilli = 100
	if e := s.ValidateForBundle(b); e != nil {
		t.Fatal("approved subset of environment rejected", e)
	}
	if s.Profile.Capacity.CPUMilli != 4000 {
		t.Fatal("approval replaced known environment capacity")
	}
	after, _ := contracts.Digest(b.Members[0].Work.Units[0])
	same, _ := contracts.Digest(*b.Members[0].Work.Assignment)
	if before != after || assignment != same {
		t.Fatal("environment changed scientific/issued assignment identity")
	}
}
func TestKaggleCPUProfileRequiresExplicitSupportedEnvironment(t *testing.T) {
	for _, kind := range []string{"version", "id", "revision", "cpu", "ram", "storage", "duration", "duration-overflow", "target", "isa", "owner", "issued"} {
		t.Run(kind, func(t *testing.T) {
			s, _ := kaggleFixture()
			switch kind {
			case "version":
				s.Profile.SchemaVersion = 2
			case "id":
				s.Profile.ID = ""
			case "revision":
				s.Profile.Revision = 0
			case "cpu":
				s.Profile.Capacity.CPUMilli = 3999
			case "ram":
				s.Profile.Capacity.MemoryBytes = 0
			case "storage":
				s.Profile.Capacity.SpoolBytes = 0
			case "duration":
				s.Profile.MaxSessionSeconds = -1
			case "duration-overflow":
				s.Profile.MaxSessionSeconds = math.MaxInt64
			case "target":
				s.Profile.GOARCH = "arm64"
			case "isa":
				s.Profile.ISABaseline = "v3"
			case "owner":
				s.OwnerID = ""
			case "issued":
				s.IssuedAt = time.Time{}
			}
			if s.Validate() == nil {
				t.Fatal("invented/default/unsupported environmental approval accepted", kind)
			}
		})
	}
}
func TestKaggleCPUFixedSessionRejectsUnboundBudgetsTargetsAndCapabilities(t *testing.T) {
	for _, kind := range []string{"missing-budget", "identity", "host", "policy", "capacity", "baseline", "process-bound", "process-overflow", "remote-overhead", "remote-retained", "original-window", "window-renewal", "runtime", "arch", "isa", "hardcap", "unknowncap", "gpu", "aggregate", "overflow"} {
		t.Run(kind, func(t *testing.T) {
			s, b := kaggleFixture()
			w := &b.Members[0].Work
			switch kind {
			case "missing-budget":
				w.Budget = nil
			case "identity":
				w.Assignment.SessionID = "other"
			case "host":
				w.Budget.Approval.HostID = "other"
			case "policy":
				w.Budget.PolicyRevision++
			case "capacity":
				w.Budget.Approval.Limits.CPUMilli = 4001
			case "baseline":
				w.Budget.Approval.Baseline.MemoryBytes = math.MaxInt64
			case "process-bound":
				w.Budget.Approval.MaxAssignments = 0
			case "process-overflow":
				w.Budget.Approval.MaxAssignments = 65
			case "remote-overhead":
				w.Budget.ControllerOverhead.CPUMilli = 1
			case "remote-retained":
				w.Budget.OtherRetainedSpoolBytes = 1
			case "original-window":
				w.Assignment.HandoffDeadline = s.IssuedAt.Add(601 * time.Second)
			case "window-renewal":
				s.IssuedAt = w.Assignment.StopNewUnitsAt.Add(time.Second)
			case "runtime":
				b.RuntimeRefs[0].GOOS = "darwin"
			case "arch":
				b.RuntimeRefs[0].GOARCH = "arm64"
			case "isa":
				b.RuntimeRefs[0].ISABaseline = "v3"
			case "hardcap":
				w.Assignment.Allocation.RequiresHardTreeMemory = true
			case "unknowncap":
				w.Units[0].RequiredCapabilities = []string{"unknown"}
			case "gpu":
				w.Units[0].RequiredCapabilities = []string{"gpu"}
			case "aggregate":
				w.Budget.Approval.Baseline.MemoryBytes = w.Budget.Approval.Limits.MemoryBytes
			case "overflow":
				s.Profile.Capacity.MemoryBytes = math.MaxInt64
				w.Budget.Approval.Limits.MemoryBytes = math.MaxInt64
				w.Budget.Approval.Baseline.MemoryBytes = math.MaxInt64
			}
			if s.ValidateForBundle(b) == nil {
				t.Fatal("unqualified fixed batch accepted", kind)
			}
		})
	}
}
func TestKaggleCPUConsistentIssuedBudgetIsOnlyProcessAndBaselineAuthority(t *testing.T) {
	for _, kind := range []string{"consistent", "different-budget", "too-many", "exclusive"} {
		t.Run(kind, func(t *testing.T) {
			s, b := kaggleFixture()
			member := b.Members[0]
			a := *member.Work.Assignment
			a.AssignmentID = "second"
			a.RunID = "second-run"
			member.Work.Assignment = &a
			member.AssignmentDigest, _ = contracts.Digest(a)
			b.Members = append(b.Members, member)
			switch kind {
			case "different-budget":
				budget := *member.Work.Budget
				budget.Approval.Baseline.CPUMilli = 1
				b.Members[1].Work.Budget = &budget
			case "too-many":
				b.Members[0].Work.Budget.Approval.MaxAssignments = 1
			case "exclusive":
				a.Allocation.Exclusive = true
			}
			e := s.ValidateForBundle(b)
			if kind == "consistent" {
				if e != nil {
					t.Fatal(e)
				}
			} else if e == nil {
				t.Fatal("conflicting/beyond-bound batch accepted", kind)
			}
		})
	}
}
func TestFiniteBundleKaggleCPUOptionalWireAndImmutableAuthority(t *testing.T) {
	native := finiteFixture().Bundle
	body, e := json.Marshal(native)
	if e != nil {
		t.Fatal(e)
	}
	if strings.Contains(string(body), "kaggle_cpu") {
		t.Fatal("nil profile changed native bundle wire contract")
	}
	before, _ := contracts.Digest(native)
	if e = native.Validate(); e != nil {
		t.Fatal(e)
	}
	session, b := kaggleFixture()
	without, _ := contracts.Digest(b)
	assignment := b.Members[0].AssignmentDigest
	b.KaggleCPU = &session
	if e = b.Validate(); e != nil {
		t.Fatal(e)
	}
	with, _ := contracts.Digest(b)
	if without == with || assignment != b.Members[0].AssignmentDigest {
		t.Fatal("authority must bind sealed manifest, not rewrite issued scientific work")
	}
	b.KaggleCPU.Profile.Revision++
	changed, _ := contracts.Digest(b)
	if with == changed {
		t.Fatal("environment revision escaped bundle digest")
	}
	b.KaggleCPU.Profile.Capacity.CPUMilli = 8000
	if b.Validate() == nil {
		t.Fatal("non-CPU4 environment accepted")
	}
	after, _ := contracts.Digest(native)
	if before != after {
		t.Fatal("Kaggle mode mutated native mode")
	}
}

func TestKaggleCPUProvisionedSnapshotChangesBundleAuthorityNotScience(t *testing.T) {
	s, _ := kaggleFixture()
	first, _ := contracts.Digest(s)
	s.Profile.Revision++
	second, _ := contracts.Digest(s)
	if first == second || strings.TrimSpace(second) == "" {
		t.Fatal("profile/session snapshot was not immutable digest input")
	}
}
