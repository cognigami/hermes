package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"path/filepath"
	"testing"
	"time"
)

type fcFixture struct {
	c       *Controller
	cfg     Config
	profile contracts.KaggleCPUProfile
	runtime contracts.FiniteRuntimeRef
	request KaggleCPUPlanRequest
}

func fcNew(t *testing.T) *fcFixture {
	t.Helper()
	p := fixtureResourcePolicy([]string{"local"})
	p.Hosts = append(p.Hosts, contracts.HostApproval{HostID: "cpu-budget", Limits: contracts.ResourceVector{CPUMilli: 800, MemoryBytes: 512 << 20, SpoolBytes: 64 << 20}, Baseline: contracts.ResourceVector{CPUMilli: 125, MemoryBytes: 64 << 20, SpoolBytes: 8 << 20}, MaxAssignments: 4})
	cfg := ingressConfig(t, filepath.Join(t.TempDir(), "controller"), p)
	c := ingressOpen(t, cfg)
	profile := contracts.KaggleCPUProfile{SchemaVersion: 1, ID: "cpu-four", Revision: 1, Capacity: contracts.ResourceVector{CPUMilli: 4000, MemoryBytes: 2 << 30, SpoolBytes: 256 << 20}, MaxSessionSeconds: 3600, GOARCH: "amd64", ISABaseline: "v1"}
	data := []byte("verified Linux runtime metadata fixture; never executed")
	artifact := contracts.Artifact{Digest: contracts.Hash(data), Size: int64(len(data)), MediaType: "application/octet-stream"}
	if e := c.PublishArtifact(context.Background(), artifact.Digest, artifact.Size, "", bytes.NewReader(data)); e != nil {
		t.Fatal(e)
	}
	ref := contracts.FiniteRuntimeRef{Runtime: cfg.Runtime, GOOS: "linux", GOARCH: "amd64", ISABaseline: "v1", Executable: artifact}
	if e := c.ConfigureKaggleCPUPlanning(context.Background(), profile, "cpu-budget", []contracts.FiniteRuntimeRef{ref}); e != nil {
		t.Fatal(e)
	}
	now := time.Now().UTC()
	request := KaggleCPUPlanRequest{SchemaVersion: 1, RequestID: "cpu-plan", BundleID: "cpu-bundle", MemberLimit: 2, StopNewUnitsAt: now.Add(20 * time.Minute), TerminateAt: now.Add(25 * time.Minute), HandoffDeadline: now.Add(30 * time.Minute)}
	return &fcFixture{c, cfg, profile, ref, request}
}
func fcSubmit(t *testing.T, c *Controller, id string, alter func(*contracts.Submission)) {
	t.Helper()
	s := submission(id)
	s.Units = s.Units[:2]
	s.Packages = s.Packages[:1]
	second := s.Packages[0]
	second.PackageID = "second"
	second.Units = append([]contracts.UnitRef(nil), second.Units[1:]...)
	s.Packages[0].Units = s.Packages[0].Units[:1]
	s.Packages = append(s.Packages, second)
	if alter != nil {
		alter(&s)
	}
	if _, e := c.mutate(context.Background(), "operator", s.RequestID, s, func(tx *sql.Tx) (any, error) { return c.submit(tx, s) }); e != nil {
		t.Fatal(e)
	}
}
func fcPlan(t *testing.T, f *fcFixture) (ManagedSession, contracts.FiniteBundleEnvelope) {
	t.Helper()
	owner, e := f.c.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, f.request)
	if e != nil {
		t.Fatal(e)
	}
	bundle, e := f.c.FiniteBundle(context.Background(), owner.BundleID)
	if e != nil {
		t.Fatal(e)
	}
	if e = bundle.Validate(); e != nil {
		t.Fatal(e)
	}
	return owner, bundle
}

func TestFixedCPUPlanningProvisionedNotObservedAndSeparateDomains(t *testing.T) {
	f := fcNew(t)
	fcSubmit(t, f.c, "first", nil)
	owner, bundle := fcPlan(t, f)
	if bundle.Bundle.KaggleCPU == nil || bundle.Bundle.KaggleCPU.OwnerID != owner.ID || owner.ProviderKind != fixedCPUPlannedKind || len(bundle.Bundle.Members) != 2 {
		t.Fatal("not one fixed group", owner)
	}
	if ingressCount(t, f.c, "host_observations") != 0 || ingressCount(t, f.c, "worker_spool_accounts") != 0 {
		t.Fatal("planning fabricated registration/inventory")
	}
	for _, m := range bundle.Bundle.Members {
		a := m.Work.Assignment
		if !a.StopNewUnitsAt.Equal(f.request.StopNewUnitsAt) || !a.HandoffDeadline.Equal(f.request.HandoffDeadline) {
			t.Fatal("native default rebased explicit window")
		}
		if m.Work.Budget.Approval.Limits.CPUMilli != 800 || bundle.Bundle.KaggleCPU.Profile.Capacity.CPUMilli != 4000 {
			t.Fatal("capacity confused with approved budget")
		}
		var receipt int
		f.c.db.QueryRow("SELECT receipt FROM assignments WHERE id=?", a.AssignmentID).Scan(&receipt)
		if receipt != 0 {
			t.Fatal("fabricated receipt")
		}
		if f.c.allowedWorker(a.WorkerID) {
			t.Fatal("fixed identity enabled online worker authentication")
		}
	}
	if _, e := f.c.AdvanceManagedSession(context.Background(), &msProvider{}, nil); !errors.Is(e, ErrManagedUnavailable) {
		t.Fatal("Darwin fake selected Linux planned owner", e)
	}
	fcSubmit(t, f.c, "second", nil)
	f.request.RequestID = "cpu-plan-second"
	f.request.BundleID = "cpu-bundle-second"
	second, other := fcPlan(t, f)
	if second.ID == owner.ID || other.Bundle.HostID == bundle.Bundle.HostID || len(other.Bundle.Members) != 2 {
		t.Fatal("independent notebook capacities aggregated as one host")
	}
}
func TestFixedCPUControlStatusBoundIngestAndIssuedBudgetAfterConfigChange(t *testing.T) {
	f := fcNew(t)
	fcSubmit(t, f.c, "control", nil)
	owner, bundle := fcPlan(t, f)
	m := bundle.Bundle.Members[0]
	a := *m.Work.Assignment
	status, e := f.c.ResourceStatus(context.Background(), bundle.Bundle.HostID)
	if e != nil || status.KaggleCPU == nil || status.Observed != nil || !status.CapacityKnown || status.KnownReserved.CPUMilli != 625 || status.EffectiveLimit.CPUMilli != 800 {
		t.Fatal("status not issued authority", status, e)
	}
	if _, e = f.c.ResourceStatus(context.Background(), "managed-forged-host"); e == nil {
		t.Fatal("prefix became host authority")
	}
	reservationControl(t, f.c, "worker", a.WorkerID, "drain", 0)
	control, e := f.c.ControlStatus(context.Background(), "worker", a.WorkerID)
	if e != nil || !control.IssuancePaused || control.LiveAssignments != 2 {
		t.Fatal(control, e)
	}
	if _, e = f.c.ControlStatus(context.Background(), "worker", owner.ID+"-worker-forged"); e == nil {
		t.Fatal("unknown dynamic control target accepted")
	}
	candidate, data := singleCandidate(a, m.Work.Units[0])
	file := candidate.Files[0].Artifact
	if e = f.c.PublishFiniteArtifact(context.Background(), bundle.BundleDigest, m.AssignmentDigest, a.AssignmentID, file.Digest, file.Size, bytes.NewReader(data)); e != nil {
		t.Fatal(e)
	}
	report := contracts.CandidateReport{Receipt: finiteReceipt(a, "cpu-candidate"), Candidate: candidate}
	ack, e := f.c.ImportFiniteCandidate(context.Background(), bundle.BundleDigest, report)
	if e != nil || finiteRawCount(ack) != 1 {
		t.Fatal("ordinary raw import lost fixed binding", e)
	}
	tx, e := f.c.db.Begin()
	if e != nil {
		t.Fatal(e)
	}
	work, e := f.c.work(tx, a)
	tx.Rollback()
	if e != nil || !bytes.Equal(encoded(work.Budget), encoded(m.Work.Budget)) {
		t.Fatal("later work lost sealed budget", e)
	}
	next := f.profile
	next.Revision++
	next.Capacity.MemoryBytes = 3 << 30
	if e = f.c.ConfigureKaggleCPUPlanning(context.Background(), next, "cpu-budget", nil); e != nil {
		t.Fatal(e)
	}
	replay, e := f.c.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, f.request)
	if e != nil || replay.BundleDigest != owner.BundleDigest {
		t.Fatal("config renewed old authority", e)
	}
	after, e := f.c.ResourceStatus(context.Background(), bundle.Bundle.HostID)
	if e != nil || after.KaggleCPU.Profile.Revision != 1 || !bytes.Equal(encoded(after.Approval), encoded(status.Approval)) {
		t.Fatal("status substituted newer profile", after, e)
	}
	if ingressCount(t, f.c, "execution_reports") != 0 || ingressCount(t, f.c, "acceptances") != 0 {
		t.Fatal("raw transport inferred process or science")
	}
}
func TestFixedCPUAdmissionBarriersHardCapabilitiesAndExpiry(t *testing.T) {
	for _, kind := range []string{"run-pause", "hard-capability", "unknown-capability", "expiry", "missing-runtime"} {
		t.Run(kind, func(t *testing.T) {
			f := fcNew(t)
			fcSubmit(t, f.c, "blocked", func(s *contracts.Submission) {
				for i := range s.Units {
					switch kind {
					case "hard-capability":
						s.Units[i].RequiredCapabilities = []string{"hard_tree_memory"}
					case "unknown-capability":
						s.Units[i].RequiredCapabilities = []string{"gpu:cuda"}
					}
				}
			})
			switch kind {
			case "run-pause":
				reservationControl(t, f.c, "run", "blocked", "drain", 0)
			case "expiry":
				f.request.HandoffDeadline = f.request.HandoffDeadline.Add(2 * time.Hour)
			case "missing-runtime":
				if e := f.c.ConfigureKaggleCPUPlanning(context.Background(), f.profile, "cpu-budget", nil); e != nil {
					t.Fatal(e)
				}
			}
			bindings := ingressCount(t, f.c, "host_bindings")
			if _, e := f.c.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, f.request); e == nil {
				t.Fatal("ineligible fixed work issued")
			}
			if ingressCount(t, f.c, "host_bindings") != bindings {
				t.Fatal("failed fixed seal leaked group identity binding")
			}
			for _, table := range []string{"finite_exports", "managed_sessions", "assignments", "allocation_reservations"} {
				if ingressCount(t, f.c, table) != 0 {
					t.Fatal("failed seal left state", table)
				}
			}
		})
	}
}
func TestFixedCPUUsesSharedAggregateBudgetsAndExclusiveAdmission(t *testing.T) {
	for _, kind := range []string{"cpu", "memory", "spool", "exclusive"} {
		t.Run(kind, func(t *testing.T) {
			f := fcNew(t)
			var next contracts.ResourcePolicy
			if e := json.Unmarshal(encoded(f.cfg.ResourcePolicy), &next); e != nil {
				t.Fatal(e)
			}
			next.Revision++
			for i := range next.Hosts {
				if next.Hosts[i].HostID != "cpu-budget" {
					continue
				}
				switch kind {
				case "cpu":
					next.Hosts[i].Limits.CPUMilli = 500
				case "memory":
					next.Hosts[i].Limits.MemoryBytes = 128 << 20
				case "spool":
					next.Hosts[i].Limits.SpoolBytes = 16 << 20
				}
			}
			if kind == "exclusive" {
				next.Profiles = next.Profiles[1:]
			}
			ingressPolicyChange(t, f.c, next)
			fcSubmit(t, f.c, "bounded", nil)
			_, bundle := fcPlan(t, f)
			if len(bundle.Bundle.Members) != 1 {
				t.Fatal("aggregate bound bypassed", kind, len(bundle.Bundle.Members))
			}
			if kind == "exclusive" && !bundle.Bundle.Members[0].Work.Assignment.Allocation.Exclusive {
				t.Fatal("exclusive reservation lost")
			}
		})
	}
}
func TestFixedCPUExistingIdentityCollisionNeverRemaps(t *testing.T) {
	f := fcNew(t)
	fcSubmit(t, f.c, "collision", nil)
	id := "managed-" + contracts.Hash([]byte(f.request.BundleID))
	host := id + "-host"
	if _, e := f.c.db.Exec("INSERT INTO host_bindings VALUES(?,?)", host, "different-existing-worker"); e != nil {
		t.Fatal(e)
	}
	if _, e := f.c.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, f.request); e == nil {
		t.Fatal("group identity collision accepted")
	}
	var worker string
	if e := f.c.db.QueryRow("SELECT worker_id FROM host_bindings WHERE host_id=?", host).Scan(&worker); e != nil || worker != "different-existing-worker" {
		t.Fatal("existing identity remapped", worker, e)
	}
	if ingressCount(t, f.c, "assignments") != 0 || ingressCount(t, f.c, "managed_sessions") != 0 {
		t.Fatal("collision left partial authority")
	}
}
func TestFixedCPURestartDisablesNewPlansButRetainsOldAuthority(t *testing.T) {
	f := fcNew(t)
	fcSubmit(t, f.c, "restart", nil)
	owner, bundle := fcPlan(t, f)
	f.c.Close()
	c, e := Open(f.cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	replay, e := c.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, f.request)
	if e != nil || replay.BundleDigest != owner.BundleDigest {
		t.Fatal("old plan not recoverable without config", e)
	}
	fresh := f.request
	fresh.RequestID = "new-plan"
	fresh.BundleID = "new-bundle"
	if _, e = c.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, fresh); e == nil {
		t.Fatal("local approval restored on restart")
	}
	status, e := c.ResourceStatus(context.Background(), bundle.Bundle.HostID)
	if e != nil || status.KaggleCPU == nil || status.Observed != nil {
		t.Fatal("old authority unreadable", e)
	}
}
