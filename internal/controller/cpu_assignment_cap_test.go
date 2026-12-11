package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"hermes/internal/contracts"
)

func cpuPacketSubmission(t *testing.T, c *Controller, run string, count int) {
	t.Helper()
	s := contracts.Submission{SchemaVersion: 1, RequestID: "submit-" + run, RunID: run}
	p := contracts.Package{SchemaVersion: 1, PackageID: "original-packet"}
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("%s-%02d", run, i)
		u := contracts.Unit{SchemaVersion: 1, UnitID: id, SpecDigest: contracts.Hash([]byte(id)), Operation: "synthetic-v1", Runtime: c.cfg.Runtime, Validator: c.cfg.Validator}
		s.Units = append(s.Units, u)
		p.Units = append(p.Units, contracts.UnitRef{UnitID: id, SpecDigest: u.SpecDigest})
	}
	s.Packages = []contracts.Package{p}
	if _, err := c.mutate(context.Background(), "operator", s.RequestID, s, func(tx *sql.Tx) (any, error) { return c.submit(tx, s) }); err != nil {
		t.Fatal(err)
	}
}
func cpuCapFixture(t *testing.T) *fcFixture {
	t.Helper()
	f := fcNew(t)
	p := copyFixturePolicy(t, f.cfg.ResourcePolicy)
	p.Revision++
	for i := range p.Hosts {
		if p.Hosts[i].HostID == "cpu-budget" {
			p.Hosts[i].Limits = contracts.ResourceVector{CPUMilli: 2000, MemoryBytes: 1 << 30, SpoolBytes: 128 << 20}
		}
		// Nine unresolved original output envelopes remain honestly reserved.
		if p.Hosts[i].HostID == p.ControllerHostID {
			p.Hosts[i].Limits.SpoolBytes = 256 << 20
		}
	}
	ingressPolicyChange(t, f.c, p)
	f.request.MemberLimit = 4
	return f
}
func TestCPUAssignmentUnitCapKeepsFourMembersAndUnownedTailsEligible(t *testing.T) {
	f := cpuCapFixture(t)
	cpuPacketSubmission(t, f.c, "nine", 9)
	cfg := ManagedConfig{MaxSessions: 5, WorkersPerSession: 4, MaxUnitsPerAssignment: 1}
	seen := map[string]bool{}
	for batch, want := range []int{4, 4, 1} {
		r := f.request
		r.RequestID = fmt.Sprintf("cap-request-%d", batch)
		r.BundleID = fmt.Sprintf("cap-bundle-%d", batch)
		owner, err := f.c.CreateKaggleCPUSession(context.Background(), cfg, r)
		if err != nil {
			t.Fatal(err)
		}
		env, err := f.c.FiniteBundle(context.Background(), owner.BundleID)
		if err != nil {
			t.Fatal(err)
		}
		if len(env.Bundle.Members) != want || owner.WorkersPerSession != 4 {
			t.Fatal("unit cap changed process/member limit", batch, len(env.Bundle.Members), owner.WorkersPerSession, env.Bundle.Members[0].Work.Budget.Approval, env.Bundle.Members[0].Work.Assignment.Allocation)
		}
		for _, m := range env.Bundle.Members {
			if len(m.Work.Assignment.Units) != 1 || len(m.Work.Units) != 1 || len(m.Work.Package.Units) != 9 {
				t.Fatal("cap changed graph/package or failed to bound assignment")
			}
			u := m.Work.Assignment.Units[0]
			if seen[u.UnitID] {
				t.Fatal("tail duplicated", u)
			}
			seen[u.UnitID] = true
		}
	}
	if len(seen) != 9 {
		t.Fatal("missing unowned tail", seen)
	}
	r := f.request
	r.RequestID = "cap-empty"
	r.BundleID = "cap-empty"
	if _, err := f.c.CreateKaggleCPUSession(context.Background(), cfg, r); !errors.Is(err, ErrFiniteUnavailable) {
		t.Fatal("owned tails became new work", err)
	}
}
func TestCPUAssignmentCapDefaultAndHistoricalReplayUnchanged(t *testing.T) {
	f := cpuCapFixture(t)
	cpuPacketSubmission(t, f.c, "old-nine", 9)
	cfg := ManagedConfig{MaxSessions: 5, WorkersPerSession: 4}
	owner, err := f.c.CreateKaggleCPUSession(context.Background(), cfg, f.request)
	if err != nil {
		t.Fatal(err)
	}
	original, err := f.c.FiniteBundle(context.Background(), owner.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	if len(original.Bundle.Members) != 1 || len(original.Bundle.Members[0].Work.Assignment.Units) != 9 {
		t.Fatal("absent cap changed historical selector")
	}
	cfg.MaxUnitsPerAssignment = 1
	replay, err := f.c.CreateKaggleCPUSession(context.Background(), cfg, f.request)
	if err != nil || replay.ID != owner.ID {
		t.Fatal("new cap changed old request identity", err)
	}
	retained, err := f.c.FiniteBundle(context.Background(), owner.BundleID)
	if err != nil || !bytes.Equal(encoded(original), encoded(retained)) {
		t.Fatal("cap reinterpreted old sealed bytes", err)
	}
	cpuPacketSubmission(t, f.c, "new-nine", 9)
	r := f.request
	r.RequestID = "future-capped"
	r.BundleID = "future-capped"
	future, err := f.c.CreateKaggleCPUSession(context.Background(), cfg, r)
	if err != nil {
		t.Fatal(err)
	}
	env, err := f.c.FiniteBundle(context.Background(), future.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range env.Bundle.Members {
		if len(m.Work.Assignment.Units) != 1 {
			t.Fatal("fresh CPU seal ignored new server cap")
		}
	}
	// The same server approval must not cap ordinary connected-native packets.
	seedFixtureInventory(t, f.c)
	var work contracts.Work
	body, err := f.c.mutate(context.Background(), "worker:local", "native-cap-isolation", contracts.PollRequest{SchemaVersion: 1, RequestID: "native-cap-isolation", WorkerID: "local", SessionID: "native-cap-isolation"}, func(tx *sql.Tx) (any, error) {
		return f.c.poll(tx, contracts.PollRequest{SchemaVersion: 1, RequestID: "native-cap-isolation", WorkerID: "local", SessionID: "native-cap-isolation"})
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = contracts.Decode(bytes.NewReader(body), &work); err != nil {
		t.Fatal(err)
	}
	if work.Assignment == nil || len(work.Assignment.Units) <= 1 {
		t.Fatal("CPU cap leaked into connected native selector", work.Assignment)
	}
}
func TestCPUAssignmentCapCanTightenExistingStandingServiceWithoutDigestMigration(t *testing.T) {
	f := cpuCapFixture(t)
	cpuPacketSubmission(t, f.c, "standing-old", 9)
	cfg := ManagedConfig{MaxSessions: 5, WorkersPerSession: 4}
	r := standingCPURequest()
	r.MemberLimit = 4
	owner, err := f.c.IssueStandingKaggleCPU(context.Background(), cfg, r)
	if err != nil {
		t.Fatal(err)
	}
	original, err := f.c.FiniteBundle(context.Background(), owner.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxUnitsPerAssignment = 1
	replay, err := f.c.IssueStandingKaggleCPU(context.Background(), cfg, r)
	if err != nil || replay.ID != owner.ID {
		t.Fatal("standing replay changed under cap", err)
	}
	cpuPacketSubmission(t, f.c, "standing-future", 9)
	r.Ordinal++
	future, err := f.c.IssueStandingKaggleCPU(context.Background(), cfg, r)
	if err != nil {
		t.Fatal("server cap demanded frozen standing-template migration", err)
	}
	env, err := f.c.FiniteBundle(context.Background(), future.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range env.Bundle.Members {
		if len(m.Work.Assignment.Units) != 1 {
			t.Fatal("future standing seal not capped")
		}
	}
	retained, err := f.c.FiniteBundle(context.Background(), owner.BundleID)
	if err != nil || !bytes.Equal(encoded(original), encoded(retained)) {
		t.Fatal("old standing bytes changed", err)
	}
}
