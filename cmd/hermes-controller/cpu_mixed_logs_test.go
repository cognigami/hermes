package main

import (
	"context"
	"errors"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
)

// Existing ordinary managed rows return empty standing provenance, not
// sql.ErrNoRows. These tests protect the supported mixed configuration order;
// they are controls for the original factory, not a reproduced defect.
func TestCPUManagedLogsMixedStandingFirstThenFixedOrPlan(t *testing.T) {
	for _, mode := range []string{"fixed", "plan"} {
		t.Run(mode, func(t *testing.T) {
			f := cmsNew(t)
			cfg := f.cfg
			if mode == "plan" {
				cfg = cicAuto(t, f)
				cfg.OwnerID = ""
				cfg.PlanRequest = &contracts.KaggleCPUPlanRequest{SchemaVersion: 1, RequestID: "mixed-logs-plan", BundleID: f.owner.BundleID, MemberLimit: 1, StopNewUnitsAt: f.plan.Bundle.Bundle.Members[0].Work.Assignment.StopNewUnitsAt, TerminateAt: f.plan.Bundle.Bundle.Members[0].Work.Assignment.TerminateAt, HandoffDeadline: f.plan.Bundle.Bundle.Members[0].Work.Assignment.HandoffDeadline}
			}
			prepared, calls := cpuLogsFrozenFixture(t, f, cfg)
			owner := f.owner
			// The persisted owner is real. Factory-only execution/pin descriptors
			// are synthetic; controller route/catalog guards are tested separately.
			owner.Execution = &kaggle.Ref{Owner: cfg.HTTP.Owner, Slug: cfg.HTTP.Slug, Version: 7, Private: true}
			if cfg.Input != nil {
				input := cfg.Input.Ref
				owner.Input = &input
			} else {
				owner.Input = &kaggle.Ref{Owner: cfg.InputStaging.Dataset.Owner, Slug: cfg.InputStaging.Dataset.Slug, Version: 1, Private: true}
			}
			owner.PreparedSource = &contracts.Artifact{Digest: contracts.Hash([]byte("inert pinned source metadata")), Size: 27}
			first := standingTemplateFixture()
			first.StandingPlan.ServiceID = "unrelated-first"
			second := standingTemplateFixture()
			second.StandingPlan.ServiceID = "unrelated-second"
			entries := []*cpuServiceEntry{
				{prepared: &cpuPreparedService{cfg: first, standingDigest: contracts.Hash([]byte("first"))}},
				{prepared: &cpuPreparedService{cfg: second, standingDigest: contracts.Hash([]byte("second"))}},
				{prepared: prepared},
			}
			source := cpuManagedLogSource(f.c, entries)
			provider, err := source(context.Background(), owner)
			if err != nil {
				t.Fatal("earlier standing entry hid matching real fixed/plan source", err)
			}
			end, err := provider.ReadLogs(context.Background(), *owner.Execution, func(kaggle.CPULogEntry) error { return nil })
			if err != nil || end != "eof" || calls.Load() != 1 {
				t.Fatal(end, err, calls.Load())
			}
			foreign := owner
			foreign.ID = f.other.ID
			if _, err = source(context.Background(), foreign); !errors.Is(err, controller.ErrManagedUnavailable) || calls.Load() != 1 {
				t.Fatal("unconfigured real owner reached provider I/O", err, calls.Load())
			}
			if err = f.c.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err = source(context.Background(), owner); err == nil || errors.Is(err, controller.ErrManagedUnavailable) || calls.Load() != 1 {
				t.Fatal("real DB failure hidden as nonmatch", err, calls.Load())
			}
		})
	}
}
