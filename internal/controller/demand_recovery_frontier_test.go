package controller

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func drSubmitWhole(t *testing.T, f *fcFixture, s contracts.Submission) {
	t.Helper()
	if _, err := f.c.mutate(context.Background(), "operator", s.RequestID, s, func(tx *sql.Tx) (any, error) { return f.c.submit(tx, s) }); err != nil {
		t.Fatal(err)
	}
}
func TestDemandRecoveryMissingSetAndCoveredReplacement(t *testing.T) {
	f := fcNew(t)
	s := submission("frontier")
	aPackage := s.Packages[0]
	bPackage := aPackage
	aPackage.Units = aPackage.Units[:1]
	bPackage.PackageID = "other-prerequisite"
	bPackage.Units = bPackage.Units[1:]
	s.Packages = []contracts.Package{aPackage, bPackage, s.Packages[1]}
	drSubmitWhole(t, f, s)
	owner, env := fcPlan(t, f)
	if len(env.Bundle.Members) != 2 {
		t.Fatal("two original prerequisite reservations required")
	}
	owner = drPrepared(t, f, owner, env)
	drCollect(t, f, owner, &kaggle.CPUHTTPError{Status: 429})
	f.request.MemberLimit = 1
	d, err := drNext(t, f, "frontier-first")
	if err != nil {
		t.Fatal("two inaccessible prerequisites deadlocked", err)
	}
	var e ManagedSession
	for attempt := 0; attempt < 3; attempt++ {
		e, err = drNext(t, f, "frontier-second")
		if err == nil {
			break
		}
		if !errors.Is(err, ErrFiniteUnavailable) {
			t.Fatal(err)
		}
	}
	if err != nil || e.ID == d.ID {
		t.Fatal("covered progressing first replacement blocked other prerequisite", err)
	}
	for _, unit := range []string{"a", "b"} {
		status, err := f.c.UnitStatus(context.Background(), s.RunID, unit)
		if err != nil || len(status.Owners) != 2 || status.AttemptsUsed != 2 {
			t.Fatal("not one replacement per missing prerequisite", status, err)
		}
	}
}
func TestDemandRecoveryHealthyMissingPrerequisiteBlocksOnlyItsWitness(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		t.Run(fmt.Sprint(explicit), func(t *testing.T) {
			f := fcNew(t)
			s := submission("healthy-prerequisite")
			p := s.Packages[0]
			q := p
			p.Units = p.Units[:1]
			q.PackageID = "healthy"
			q.Units = q.Units[1:]
			s.Packages = []contracts.Package{p, q, s.Packages[1]}
			if explicit {
				extra := s.Units[0]
				extra.UnitID = "needs-only-a"
				extra.SpecDigest = contracts.Hash([]byte("only-a"))
				extra.Dependencies = []string{"a"}
				s.Units = append(s.Units, extra)
				s.Packages = append(s.Packages, contracts.Package{SchemaVersion: 1, PackageID: "only-a", Units: []contracts.UnitRef{{UnitID: extra.UnitID, SpecDigest: extra.SpecDigest}}})
			}
			drSubmitWhole(t, f, s)
			f.request.MemberLimit = 1
			owner, env := fcPlan(t, f)
			owner = drPrepared(t, f, owner, env)
			drCollect(t, f, owner, &kaggle.CPUHTTPError{Status: 429})
			tx, err := f.c.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			_, ok, err := f.c.demandReplacementWitness(tx, s.RunID, "a")
			tx.Rollback()
			if err != nil || ok != explicit {
				t.Fatal("healthy C must veto only its own B witness; independent explicit A-demand remains sufficient", ok, err)
			}
		})
	}
}

func drWorkflow(t *testing.T) (*fcFixture, contracts.WorkflowRegistration, ManagedSession, contracts.FiniteBundleEnvelope) {
	t.Helper()
	f := fcNew(t)
	if err := f.c.InstallWorkflows(context.Background()); err != nil {
		t.Fatal(err)
	}
	executable, err := os.ReadFile("/usr/bin/true")
	if err != nil {
		t.Fatal(err)
	}
	approval := WorkflowAdapterConfig{Contract: "no-invocation", RuntimeDigest: contracts.Hash(executable), Argv: []string{"/usr/bin/true"}, Timeout: time.Second, MaxMetadataBytes: contracts.MaxMetadataBytes, MaxLogBytes: contracts.MaxMessageBytes}
	initial := workflowGraph("current-stage")
	registration := contracts.WorkflowRegistration{SchemaVersion: 1, RequestID: "register", WorkflowID: "current-workflow", Contract: approval.Contract, RuntimeDigest: approval.RuntimeDigest, Settings: workflowArtifact(t, f.c, []byte(`{}`)), Initial: initial, DecisionUnit: initial.Units[0].UnitID, DecisionPath: "decision.json"}
	if _, err = f.c.RegisterWorkflow(context.Background(), registration, approval); err != nil {
		t.Fatal(err)
	}
	f.request.MemberLimit = 1
	owner, env := fcPlan(t, f)
	owner = drPrepared(t, f, owner, env)
	drCollect(t, f, owner, &kaggle.CPUHTTPError{Status: 429})
	return f, registration, owner, env
}
func TestDemandRecoveryActiveCurrentWorkflowWithoutSuccessorOrAdapterService(t *testing.T) {
	f, r, _, _ := drWorkflow(t)
	if count := workflowCount(t, f.c, "SELECT count(*) FROM workflow_intents"); count != 0 {
		t.Fatal("fixture ran future adapter")
	}
	if _, err := drNext(t, f, "workflow-current"); err != nil {
		t.Fatal("current-stage acceptance is real demand without materialized B", err)
	}
	status, err := f.c.WorkflowStatus(context.Background(), r.WorkflowID)
	if err != nil || status.Stage != 0 || status.State != "active" {
		t.Fatal("admission advanced workflow", status, err)
	}
	if count := workflowCount(t, f.c, "SELECT count(*) FROM workflow_intents"); count != 0 {
		t.Fatal("replacement invoked future adapter")
	}
}
func TestDemandRecoveryStoppedAndHistoricalWorkflowAreNotDemand(t *testing.T) {
	for _, state := range []string{"stopped", "completed", "historical"} {
		t.Run(state, func(t *testing.T) {
			f, r, _, env := drWorkflow(t)
			if state == "stopped" {
				if _, err := f.c.ControlWorkflow(context.Background(), contracts.WorkflowControl{SchemaVersion: 1, RequestID: "stop", WorkflowID: r.WorkflowID, ExpectedRevision: 1, Action: "stop", TerminateAt: time.Now().Add(time.Minute)}); err != nil {
					t.Fatal(err)
				}
			} else if state == "completed" {
				if _, err := f.c.db.Exec("UPDATE workflows SET state='completed',revision=revision+1 WHERE id=?", r.WorkflowID); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := f.c.db.Exec("UPDATE workflows SET current_stage=current_stage+1,revision=revision+1 WHERE id=?", r.WorkflowID); err != nil {
					t.Fatal(err)
				}
			}
			a := env.Bundle.Members[0].Work.Assignment
			tx, err := f.c.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			_, ok, err := f.c.demandReplacementWitness(tx, a.RunID, a.Units[0].UnitID)
			tx.Rollback()
			if err != nil || ok {
				t.Fatal("noncurrent workflow demand", state, err)
			}
		})
	}
}
func TestDemandRecoveryRestartPreservesBothOwnersChargesAndCollectionFact(t *testing.T) {
	f, owner, env := drGraph(t)
	drCollect(t, f, owner, &kaggle.CPUHTTPError{Status: 429})
	d, err := drNext(t, f, "before-restart")
	if err != nil {
		t.Fatal(err)
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	f.c = ingressOpen(t, f.cfg)
	if err = f.c.ConfigureKaggleCPUPlanning(context.Background(), f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.runtime}); err != nil {
		t.Fatal(err)
	}
	a := env.Bundle.Members[0].Work.Assignment
	status, err := f.c.UnitStatus(context.Background(), a.RunID, a.Units[0].UnitID)
	if err != nil || len(status.Owners) != 2 || status.AttemptsUsed != 2 {
		t.Fatal(status, err)
	}
	replay, err := drNext(t, f, "before-restart")
	if err != nil || replay.ID != d.ID {
		t.Fatal("restart cached replay", err)
	}
	if _, err = drNext(t, f, "after-restart"); !errors.Is(err, ErrFiniteUnavailable) {
		t.Fatal("restart spawned E while D staged", err)
	}
	var facts int
	if err = f.c.db.QueryRow("SELECT count(*) FROM managed_collection_blocks WHERE owner_id=?", owner.ID).Scan(&facts); err != nil || facts != 1 {
		t.Fatal("original retrieval evidence lost", facts, err)
	}
}
