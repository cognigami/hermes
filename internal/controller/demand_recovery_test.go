package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

type drProvider struct{ *mcProvider }

func (p *drProvider) Kind() string { return kaggle.CPUHTTPProtocol }
func drPrepared(t *testing.T, f *fcFixture, owner ManagedSession, env contracts.FiniteBundleEnvelope) ManagedSession {
	t.Helper()
	prepared := cfrPrepare(t, f, owner, env)
	ref := kaggle.Ref{Owner: "synthetic", Slug: "exact-" + owner.ID, Version: 7, Private: true}
	out, err := f.c.managedFinish(context.Background(), prepared.owner, func(current *ManagedSession) error {
		current.Execution = &ref
		current.Phase = ManagedCollecting
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return out
}
func drCollect(t *testing.T, f *fcFixture, owner ManagedSession, failure error) ManagedSession {
	t.Helper()
	msDue(t, f.c, owner.ID)
	claim, action, err := f.c.managedClaimOwner(context.Background(), fixedCPUPlannedKind, owner.ID)
	if err != nil || action != "collect" {
		t.Fatal("collect claim", action, err)
	}
	base := mcFake()
	base.execution = *claim.Execution
	base.pages = []mcPage{{page: kaggle.OutputPage{}, err: failure}}
	_, err = f.c.CollectManagedOutputs(context.Background(), claim, &drProvider{base})
	if failure != nil && !errors.Is(err, failure) {
		t.Fatal("original cause lost", err)
	}
	if failure == nil && err != nil {
		t.Fatal(err)
	}
	out, finishErr := f.c.managedFinish(context.Background(), claim, nil, err)
	if failure == nil && finishErr != nil {
		t.Fatal(finishErr)
	}
	return out
}
func drGraph(t *testing.T) (*fcFixture, ManagedSession, contracts.FiniteBundleEnvelope) {
	t.Helper()
	f := fcNew(t)
	fcSubmit(t, f.c, "demand", func(s *contracts.Submission) { s.Units[1].Dependencies = []string{s.Units[0].UnitID} })
	f.request.MemberLimit = 1
	owner, env := fcPlan(t, f)
	owner = drPrepared(t, f, owner, env)
	return f, owner, env
}
func drNext(t *testing.T, f *fcFixture, label string) (ManagedSession, error) {
	t.Helper()
	r := f.request
	r.RequestID = "request-" + label
	r.BundleID = "bundle-" + label
	return f.c.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, r)
}
func TestDemandRecoveryCleanCollection429Provenance(t *testing.T) {
	remote := &kaggle.CPUHTTPError{Status: 429}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{{"actual", remote, true}, {"wrap", fmt.Errorf("operation: %w", remote), true}, {"two_remote", errors.Join(remote, &kaggle.CPUHTTPError{Status: 429}), true}, {"sql", errors.Join(remote, errors.New("sql failure")), false}, {"canceled", errors.Join(remote, context.Canceled), false}, {"other_remote", errors.Join(remote, &kaggle.CPUHTTPError{Status: 500}), false}, {"text", errors.New("HTTP429"), false}} {
		t.Run(tc.name, func(t *testing.T) {
			if got := cleanCollection429(tc.err); got != tc.want {
				t.Fatal(got)
			}
		})
	}
}
func TestDemandRecoveryPublicSealPreservesAChargesReplayAndProgressGate(t *testing.T) {
	f, owner, env := drGraph(t)
	owner = drCollect(t, f, owner, &kaggle.CPUHTTPError{Status: 429})
	a := env.Bundle.Members[0].Work.Assignment
	d, err := drNext(t, f, "D")
	if err != nil {
		t.Fatal("bounded dependent D admission", err)
	}
	denv, err := f.c.FiniteBundle(context.Background(), d.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	da := denv.Bundle.Members[0].Work.Assignment
	if da.AssignmentID == a.AssignmentID || da.RunID != a.RunID || len(da.Units) != 1 || da.Units[0] != a.Units[0] {
		t.Fatal("replacement changed immutable scientific unit")
	}
	status, err := f.c.UnitStatus(context.Background(), a.RunID, a.Units[0].UnitID)
	if err != nil || len(status.Owners) != 2 || status.AttemptsUsed != 2 || status.Owner == nil {
		t.Fatal("not honest overlapping charges/owners", status, err)
	}
	replay, err := drNext(t, f, "D")
	if err != nil || replay.ID != d.ID {
		t.Fatal("cached replay changed rights", err)
	}
	if _, err = drNext(t, f, "E-progressing"); !errors.Is(err, ErrFiniteUnavailable) {
		t.Fatal("progressing D spawned another attempt", err)
	}
	original, err := f.c.ManagedSession(context.Background(), owner.ID)
	if err != nil || original.Execution == nil || original.PreparedSource == nil || original.Phase == ManagedClosed || !original.SlotHeld {
		t.Fatal("A was retired or rewritten", err)
	}
	// A positively never started its UNIT, even though its notebook existed. Only
	// that exact reservation may refund; D remains charged and owned.
	if _, err = f.c.ImportFiniteFinal(context.Background(), finiteNoStart(env, env.Bundle.Members[0])); err != nil {
		t.Fatal(err)
	}
	status, err = f.c.UnitStatus(context.Background(), a.RunID, a.Units[0].UnitID)
	if err != nil || status.AttemptsUsed != 1 || len(status.Owners) != 1 || status.Owners[0].AssignmentID != da.AssignmentID {
		t.Fatal("late A refund affected D", status, err)
	}
	if _, err = f.c.ImportFiniteFinal(context.Background(), finiteNoStart(env, env.Bundle.Members[0])); err != nil {
		t.Fatal(err)
	}
	status, err = f.c.UnitStatus(context.Background(), a.RunID, a.Units[0].UnitID)
	if err != nil || status.AttemptsUsed != 1 {
		t.Fatal("late duplicate refund", err)
	}
}
func TestDemandRecoveryNoDemandMixedErrorsAndRecoveredListingDoNotAuthorize(t *testing.T) {
	for _, name := range []string{"no-demand", "mixed", "recovered"} {
		t.Run(name, func(t *testing.T) {
			f := fcNew(t)
			fcSubmit(t, f.c, "isolation", func(s *contracts.Submission) {
				if name != "no-demand" {
					s.Units[1].Dependencies = []string{s.Units[0].UnitID}
				}
			})
			f.request.MemberLimit = 1
			owner, env := fcPlan(t, f)
			owner = drPrepared(t, f, owner, env)
			remote := &kaggle.CPUHTTPError{Status: 429}
			failure := error(remote)
			if name == "mixed" {
				failure = errors.Join(remote, errors.New("independent SQL fault"))
			}
			owner = drCollect(t, f, owner, failure)
			if name == "recovered" {
				drCollect(t, f, owner, nil)
			}
			if name == "no-demand" {
				tx, err := f.c.db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				a := env.Bundle.Members[0].Work.Assignment
				_, ok, err := f.c.demandReplacementWitness(tx, a.RunID, a.Units[0].UnitID)
				if err != nil || ok {
					t.Fatal("no demand qualified", err)
				}
				return
			}
			if _, err := drNext(t, f, "forbidden"); !errors.Is(err, ErrFiniteUnavailable) {
				t.Fatal("unqualified collection admitted", err)
			}
		})
	}
}
func TestDemandRecoveryDAlsoInaccessiblePermitsEWithinOriginalBudget(t *testing.T) {
	f, owner, _ := drGraph(t)
	f.c.cfg.MaxAttempts = 3
	f.cfg.MaxAttempts = 3
	drCollect(t, f, owner, &kaggle.CPUHTTPError{Status: 429})
	d, err := drNext(t, f, "D")
	if err != nil {
		t.Fatal(err)
	}
	env, err := f.c.FiniteBundle(context.Background(), d.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	d = drPrepared(t, f, d, env)
	drCollect(t, f, d, &kaggle.CPUHTTPError{Status: 429})
	e, err := drNext(t, f, "E")
	if err != nil {
		t.Fatal("every prior owner inaccessible did not permit E", err)
	}
	if e.ID == d.ID {
		t.Fatal("new rights reused D")
	}
	a := env.Bundle.Members[0].Work.Assignment
	s, err := f.c.UnitStatus(context.Background(), a.RunID, a.Units[0].UnitID)
	if err != nil || len(s.Owners) != 3 || s.AttemptsUsed != 3 {
		t.Fatal(s, err)
	}
}

// Assignment charge updates are inside the existing seal request transaction.
func TestDemandRecoverySealFaultCannotLeaveSecondOwnerChargeOrCache(t *testing.T) {
	f, owner, env := drGraph(t)
	drCollect(t, f, owner, &kaggle.CPUHTTPError{Status: 429})
	if _, err := f.c.db.Exec("CREATE TRIGGER fail_replacement BEFORE INSERT ON demand_replacements BEGIN SELECT RAISE(ABORT,'replacement fault'); END"); err != nil {
		t.Fatal(err)
	}
	if _, err := drNext(t, f, "fault"); err == nil {
		t.Fatal("fault not surfaced")
	}
	a := env.Bundle.Members[0].Work.Assignment
	var owners, used, charges int
	if err := f.c.db.QueryRow("SELECT count(*) FROM owners WHERE run_id=? AND unit_id=?", a.RunID, a.Units[0].UnitID).Scan(&owners); err != nil {
		t.Fatal(err)
	}
	if err := f.c.db.QueryRow("SELECT attempts FROM unit_attempts WHERE run_id=? AND unit_id=?", a.RunID, a.Units[0].UnitID).Scan(&used); err != nil {
		t.Fatal(err)
	}
	if err := f.c.db.QueryRow("SELECT count(*) FROM assignment_unit_charges WHERE run_id=? AND unit_id=?", a.RunID, a.Units[0].UnitID).Scan(&charges); err != nil {
		t.Fatal(err)
	}
	if owners != 1 || used != 1 || charges != 1 {
		t.Fatal("partial replacement committed", owners, used, charges)
	}
	if _, err := f.c.db.Exec("DROP TRIGGER fail_replacement"); err != nil {
		t.Fatal(err)
	}
	if _, err := drNext(t, f, "fault"); err != nil {
		t.Fatal("rolled-back request could not retry", err)
	}
}
