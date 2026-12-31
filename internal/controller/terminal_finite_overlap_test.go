package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// Metadata-only fixture: the fake provider has supplied the exact qualified
// logical terminal fact, not a process Wait, SDK final or spool-loss claim.
func terminalOverlapFixture(t *testing.T, uncertain bool, onePacket ...bool) (*fcFixture, ManagedSession, contracts.FiniteBundleEnvelope) {
	t.Helper()
	f := fcNew(t)
	fcSubmit(t, f.c, "independent", func(s *contracts.Submission) {
		if len(onePacket) > 0 && onePacket[0] {
			s.Packages[0].Units = append(s.Packages[0].Units, s.Packages[1].Units...)
			s.Packages = s.Packages[:1]
		}
	})
	owner, env := fcPlan(t, f)
	owner = drPrepared(t, f, owner, env)
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	owner.ExecutionTerminal = true
	owner.SlotHeld = false
	if err = managedSave(tx, owner); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if uncertain {
		for _, m := range env.Bundle.Members {
			a := *m.Work.Assignment
			r := contracts.ReconcileRequest{Receipt: finiteReceipt(a, "uncertain-"+a.AssignmentID), Revision: 1, AssignmentDigest: m.AssignmentDigest, ProcessStarted: true, Started: []string{a.Units[0].UnitID}, OperationalReason: "enforcement uncertainty: leaf exit proof unavailable"}
			inventory := contracts.FiniteFinalInventory{SchemaVersion: 1, BundleDigest: env.BundleDigest, AssignmentDigest: m.AssignmentDigest, Uncertain: true, Reconciliation: r}
			if _, err = f.c.ImportFiniteFinal(context.Background(), inventory); err != nil {
				t.Fatal(err)
			}
		}
	}
	return f, owner, env
}
func terminalOverlapRequest(t *testing.T, c *Controller, a contracts.Assignment) contracts.UnitRepairRequest {
	t.Helper()
	u := a.Units[0]
	s, err := c.UnitStatus(context.Background(), a.RunID, u.UnitID)
	if err != nil {
		t.Fatal(err)
	}
	approval := &contracts.TerminalFiniteOverlapApproval{AcceptDuplicateExecution: true}
	for _, owner := range s.Owners {
		approval.Owners = append(approval.Owners, contracts.TerminalFiniteOverlapOwner{AssignmentID: owner.AssignmentID, AssignmentDigest: owner.AssignmentDigest})
	}
	return contracts.UnitRepairRequest{SchemaVersion: 1, RequestID: "explicit-overlap-" + u.UnitID, RunID: a.RunID, UnitID: u.UnitID, SpecDigest: u.SpecDigest, ExpectedInspectionToken: s.InspectionToken, GrantAttempts: 0, Reason: "operator requests missing-only completion and accepts possible duplicate execution", TerminalFiniteOverlap: approval}
}
func ScenarioTerminalFiniteOverlapExplicitMissingOnlyAndSingleConsumption(t *testing.T, constructors HTTPConstructors) {
	for _, uncertain := range []bool{false, true} {
		name := "no-lifecycle"
		if uncertain {
			name = "uncertain-sdk"
		}
		t.Run(name, func(t *testing.T) {
			f, owner, env := terminalOverlapFixture(t, uncertain)
			ctx := context.Background()
			if _, err := drNext(t, f, "not-approved"); !errors.Is(err, ErrFiniteUnavailable) {
				t.Fatal("terminal alone authorized a duplicate", err)
			}
			a := *env.Bundle.Members[0].Work.Assignment
			request := terminalOverlapRequest(t, f.c, a)
			wire := workflowWire(t, constructors, f.c, nil)
			var result contracts.UnitStatus
			if err := wire.operator.Do(ctx, "POST", "/v1/unit-repair", request, &result); err != nil {
				t.Fatal(err)
			}
			if len(result.Owners) != 1 || result.AttemptsUsed != 1 || result.TerminalFiniteOverlapRequest != request.RequestID || result.DataLoss {
				t.Fatal("approval retired/refunded original or claimed loss", result)
			}
			if err := wire.operator.Do(ctx, "POST", "/v1/unit-repair", request, &result); err != nil {
				t.Fatal("same nonce not idempotent", err)
			}
			fresh := terminalOverlapRequest(t, f.c, a)
			fresh.RequestID += "-cannot-rearm"
			if _, err := f.c.RepairUnit(ctx, fresh); !errors.Is(err, ErrUnitRepairUnsafe) {
				t.Fatal("new nonce rearmed existing approval or leaked a SQL constraint error", err)
			}
			d, err := drNext(t, f, "approved-D")
			if err != nil {
				t.Fatal(err)
			}
			denv, err := f.c.FiniteBundle(ctx, d.BundleID)
			if err != nil {
				t.Fatal(err)
			}
			if len(denv.Bundle.Members) != 1 {
				t.Fatal("unapproved sibling leaked into replacement", denv.Bundle.Members)
			}
			da := *denv.Bundle.Members[0].Work.Assignment
			if da.AssignmentID == a.AssignmentID || da.RunID != a.RunID || len(da.Units) != 1 || da.Units[0] != a.Units[0] {
				t.Fatal("original calculation changed")
			}
			s, err := f.c.UnitStatus(ctx, a.RunID, a.Units[0].UnitID)
			if err != nil || len(s.Owners) != 2 || s.AttemptsUsed != 2 || s.TerminalFiniteOverlapAssignment != da.AssignmentID {
				t.Fatal("overlap not fully charged/consumed", s, err)
			}
			if _, err = drNext(t, f, "no-third"); !errors.Is(err, ErrFiniteUnavailable) {
				t.Fatal("progressing D spawned another copy", err)
			}
			original, err := f.c.ManagedSession(ctx, owner.ID)
			if err != nil || original.Phase == ManagedClosed || original.CollectionComplete || original.BundleDigest != owner.BundleDigest || !original.ExecutionTerminal {
				t.Fatal("original was silently resolved", original, err)
			}
			// Even a genuine never-started D refund does not re-arm the one-shot
			// operator approval. A remains owned; no third execution is authorized.
			if _, err = f.c.ImportFiniteFinal(ctx, finiteNoStart(denv, denv.Bundle.Members[0])); err != nil {
				t.Fatal(err)
			}
			if _, err = drNext(t, f, "no-rearm"); !errors.Is(err, ErrFiniteUnavailable) {
				t.Fatal("consumed approval rearmed after refund", err)
			}
			// The original bundle is immutable, including its clocks and membership.
			retained, err := f.c.FiniteBundle(ctx, owner.BundleID)
			if err != nil || !bytes.Equal(encoded(retained), encoded(env)) {
				t.Fatal("original sealed rights changed", err)
			}
		})
	}
}
func TestTerminalFiniteOverlapCleanCapacityRefusalRetainsSamePermission(t *testing.T) {
	f, owner, env := drGraph(t)
	owner = drCollect(t, f, owner, &kaggle.CPUHTTPError{Status: 429})
	owner.ExecutionTerminal = true
	owner.SlotHeld = false
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err = managedSave(tx, owner); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	a := *env.Bundle.Members[0].Work.Assignment
	r := terminalOverlapRequest(t, f.c, a)
	if _, err = f.c.RepairUnit(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	var originalApproval []byte
	if err = f.c.db.QueryRow("SELECT manifest FROM terminal_finite_overlap").Scan(&originalApproval); err != nil {
		t.Fatal(err)
	}
	d, err := drNext(t, f, "capacity-refused-D")
	if err != nil {
		t.Fatal(err)
	}
	denv, err := f.c.FiniteBundle(context.Background(), d.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	prepared := cfrPrepare(t, f, d, denv)
	retired, err := cfrCommit(t, f.c, prepared.owner, prepared.plan, prepared.result)
	if err != nil {
		t.Fatal(err)
	}
	s, err := f.c.UnitStatus(context.Background(), a.RunID, a.Units[0].UnitID)
	if err != nil || s.TerminalFiniteOverlapRequest != r.RequestID || s.TerminalFiniteOverlapAssignment != "" || s.AttemptsUsed != 1 || len(s.Owners) != 1 || s.Owners[0].AssignmentID != a.AssignmentID {
		t.Fatal("qualified never-admission burned permission or changed original owner", s, err)
	}
	var retainedApproval []byte
	if err = f.c.db.QueryRow("SELECT manifest FROM terminal_finite_overlap").Scan(&retainedApproval); err != nil || !bytes.Equal(originalApproval, retainedApproval) {
		t.Fatal("refusal replaced original approval/pins", err)
	}
	standingCPUWaitUntil(t, retired.NextDue.Add(time.Millisecond))
	retry, err := drNext(t, f, "after-qualified-refusal")
	if err != nil {
		t.Fatal("same explicit permission did not admit after normal refusal cooldown", err)
	}
	retryEnv, err := f.c.FiniteBundle(context.Background(), retry.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	newAssignment := retryEnv.Bundle.Members[0].Work.Assignment.AssignmentID
	if _, err = cfrCommit(t, f.c, retired, prepared.plan, prepared.result); err != nil {
		t.Fatal("old refusal proof replay failed", err)
	}
	s, err = f.c.UnitStatus(context.Background(), a.RunID, a.Units[0].UnitID)
	if err != nil || s.TerminalFiniteOverlapAssignment != newAssignment || s.AttemptsUsed != 2 || len(s.Owners) != 2 {
		t.Fatal("old refusal replay rearmed or refunded new reservation", s, err)
	}
	var history int
	if err = f.c.db.QueryRow("SELECT count(*) FROM demand_replacements WHERE run_id=? AND unit_id=?", a.RunID, a.Units[0].UnitID).Scan(&history); err != nil || history != 2 {
		t.Fatal("refused/retry witnesses not retained", history, err)
	}
	// A generic finite never-started final is deliberately NOT this qualified
	// provider nonadmission proof; it cannot re-arm, even with real old429 demand.
	if _, err = f.c.ImportFiniteFinal(context.Background(), finiteNoStart(retryEnv, retryEnv.Bundle.Members[0])); err != nil {
		t.Fatal(err)
	}
	if _, err = drNext(t, f, "forbidden-generic-refund-rearm"); !errors.Is(err, ErrFiniteUnavailable) {
		t.Fatal("generic final refund rearmed explicit permission", err)
	}
}

func TestTerminalFiniteOverlapConsumedApprovalCannotFallBackToAutomaticDemandAfterRefund(t *testing.T) {
	f, owner, env := drGraph(t) // B is otherwise ready except for A's missing result.
	owner = drCollect(t, f, owner, &kaggle.CPUHTTPError{Status: 429})
	owner.ExecutionTerminal = true
	owner.SlotHeld = false
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err = managedSave(tx, owner); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	a := *env.Bundle.Members[0].Work.Assignment
	// Establish that this exact original genuinely qualifies for automatic
	// clean-429/dependent demand before the stricter one-shot approval exists.
	tx, err = f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	_, automatic, err := f.c.demandReplacementWitness(tx, a.RunID, a.Units[0].UnitID)
	tx.Rollback()
	if err != nil || !automatic {
		t.Fatal("fixture lacks genuine automatic demand", automatic, err)
	}
	r := terminalOverlapRequest(t, f.c, a)
	if _, err = f.c.RepairUnit(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	d, err := drNext(t, f, "one-shot-D")
	if err != nil {
		t.Fatal(err)
	}
	denv, err := f.c.FiniteBundle(context.Background(), d.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.c.ImportFiniteFinal(context.Background(), finiteNoStart(denv, denv.Bundle.Members[0])); err != nil {
		t.Fatal(err)
	}
	s, err := f.c.UnitStatus(context.Background(), a.RunID, a.Units[0].UnitID)
	if err != nil || s.AttemptsUsed != 1 || len(s.Owners) != 1 || s.TerminalFiniteOverlapAssignment == "" {
		t.Fatal("fixture lacks genuine D refund/removal with consumed approval", s, err)
	}
	if _, err = drNext(t, f, "forbidden-second-D"); !errors.Is(err, ErrFiniteUnavailable) {
		t.Fatal("consumed explicit approval fell back to automatic clean429 demand", err)
	}
}

func TestTerminalFiniteOverlapConditionalApprovalNeverIssuesBeforeExactTerminal(t *testing.T) {
	for _, with429 := range []bool{false, true} {
		name := "healthy-active"
		if with429 {
			name = "active-clean429"
		}
		t.Run(name, func(t *testing.T) {
			f, owner, env := terminalOverlapFixture(t, false)
			owner.ExecutionTerminal = false
			owner.SlotHeld = true
			tx, err := f.c.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if err = managedSave(tx, owner); err != nil {
				tx.Rollback()
				t.Fatal(err)
			}
			if err = tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if with429 {
				owner = drCollect(t, f, owner, &kaggle.CPUHTTPError{Status: 429})
			}
			a := *env.Bundle.Members[0].Work.Assignment
			r := terminalOverlapRequest(t, f.c, a)
			if _, err = f.c.RepairUnit(context.Background(), r); err != nil {
				t.Fatal("exact known execution could not enroll conditional terminal-only approval", err)
			}
			if _, err = drNext(t, f, "active-must-not-issue"); !errors.Is(err, ErrFiniteUnavailable) {
				t.Fatal("pending approval duplicated an active owner", err)
			}
			var consumed sql.NullString
			if err = f.c.db.QueryRow("SELECT consumed_assignment FROM terminal_finite_overlap").Scan(&consumed); err != nil || consumed.Valid {
				t.Fatal("active-owner approval consumed", err)
			}
			owner.ExecutionTerminal = true
			owner.SlotHeld = false
			tx, err = f.c.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			if err = managedSave(tx, owner); err != nil {
				tx.Rollback()
				t.Fatal(err)
			}
			if err = tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if _, err = drNext(t, f, "terminal-now-issues-once"); err != nil {
				t.Fatal("genuine terminal transition did not activate original conditional approval", err)
			}
			if _, err = drNext(t, f, "terminal-no-third"); !errors.Is(err, ErrFiniteUnavailable) {
				t.Fatal("conditional approval issued more than once", err)
			}
		})
	}
}

func TestTerminalFiniteOverlapPreservesAcceptedSiblingAndApprovalSurvivesReopen(t *testing.T) {
	f, owner, env := terminalOverlapFixture(t, false, true)
	ctx := context.Background()
	if len(env.Bundle.Members) != 1 || len(env.Bundle.Members[0].Work.Assignment.Units) != 2 {
		t.Fatal("fixture must retain one original two-unit packet")
	}
	drAcceptMembers(t, f.c, env, 1)
	a := *env.Bundle.Members[0].Work.Assignment
	accepted, err := f.c.UnitStatus(ctx, a.RunID, a.Units[0].UnitID)
	if err != nil {
		t.Fatal(err)
	}
	a.Units = a.Units[1:]
	r := terminalOverlapRequest(t, f.c, a)
	if _, err = f.c.RepairUnit(ctx, r); err != nil {
		t.Fatal("accepted sibling blocked exact missing-unit approval", err)
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	f.c = ingressOpen(t, f.cfg)
	if err = f.c.ConfigureKaggleCPUPlanning(ctx, f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.runtime}); err != nil {
		t.Fatal(err)
	}
	d, err := drNext(t, f, "after-approval-reopen")
	if err != nil {
		t.Fatal(err)
	}
	denv, err := f.c.FiniteBundle(ctx, d.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	if len(denv.Bundle.Members) != 1 || len(denv.Bundle.Members[0].Work.Units) != 1 || denv.Bundle.Members[0].Work.Units[0].UnitID != a.Units[0].UnitID {
		t.Fatal("accepted prefix replayed")
	}
	after, err := f.c.UnitStatus(ctx, accepted.RunID, accepted.UnitID)
	if err != nil || after.AcceptedCandidate != accepted.AcceptedCandidate || after.AttemptsUsed != accepted.AttemptsUsed || after.CandidateCount != accepted.CandidateCount {
		t.Fatal("canonical accepted sibling changed", after, err)
	}
	original, err := f.c.FiniteBundle(ctx, owner.BundleID)
	if err != nil || !bytes.Equal(encoded(env), encoded(original)) {
		t.Fatal("restart rewrote original packet", err)
	}
}

func TestTerminalFiniteOverlapAcceptedReplacementSettlesOnlyAllAcceptedOriginals(t *testing.T) {
	f, owner, env := terminalOverlapFixture(t, true)
	ctx := context.Background()
	for _, m := range env.Bundle.Members {
		r := terminalOverlapRequest(t, f.c, *m.Work.Assignment)
		if _, err := f.c.RepairUnit(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	d, err := drNext(t, f, "all-missing-D")
	if err != nil {
		t.Fatal(err)
	}
	denv, err := f.c.FiniteBundle(ctx, d.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	drAcceptMembers(t, f.c, denv, 1)
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	closed, err := f.c.settleRedundantCPUAccepted(tx, &owner)
	tx.Rollback()
	if err != nil || closed {
		t.Fatal("partially missing original closed", err)
	}
	drAcceptMembers(t, f.c, denv, -1)
	drUnresolved(t, f.c, owner.ID)
	calls := 0
	settled, err := f.c.advanceKaggleCPUOwner(ctx, owner.ID, func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		calls++
		return kaggle.CPUHTTPConfig{}, errors.New("must not call provider")
	}, nil)
	if err != nil || settled.Phase != ManagedClosed || settled.CollectionComplete || settled.ClosureReason != logicalTerminalAllAccepted || calls != 0 {
		t.Fatal("accepted originals failed metadata-only honest closure", settled, err, calls)
	}
	for _, m := range env.Bundle.Members {
		var finals, owners, refunded int
		var finalDigest string
		if err = f.c.db.QueryRow("SELECT final IS NOT NULL,(SELECT count(*) FROM owners WHERE assignment_id=?),(SELECT sum(refunded) FROM assignment_unit_charges WHERE assignment_id=?) FROM assignments WHERE id=?", m.Work.Assignment.AssignmentID, m.Work.Assignment.AssignmentID, m.Work.Assignment.AssignmentID).Scan(&finals, &owners, &refunded); err != nil {
			t.Fatal(err)
		}
		if err = f.c.db.QueryRow("SELECT final_digest FROM finite_member_ack WHERE assignment_id=?", m.Work.Assignment.AssignmentID).Scan(&finalDigest); err != nil {
			t.Fatal(err)
		}
		if finals != 0 || owners != 0 || refunded != 0 || finalDigest != "" {
			t.Fatal("closure fabricated final or refunded charged work", finals, owners, refunded, finalDigest)
		}
	}
}

func TestTerminalFiniteOverlapRejectsUnsafeAndStaleApproval(t *testing.T) {
	for _, mode := range []string{"unknown-execution", "unknown-source", "unknown-input", "native-owner", "final", "candidate-pending", "candidate-rejected", "accepted", "budget", "paused", "not-ready", "wrong-owner", "stale-token", "grant", "no-risk-consent", "workflow-historical", "workflow-stopped"} {
		t.Run(mode, func(t *testing.T) {
			f, owner, env := terminalOverlapFixture(t, false)
			a := *env.Bundle.Members[0].Work.Assignment
			r := terminalOverlapRequest(t, f.c, a)
			u := a.Units[0].UnitID
			tx, err := f.c.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "unknown-execution":
				owner.Execution = nil
				err = managedSave(tx, owner)
			case "unknown-source":
				owner.PreparedSource = nil
				err = managedSave(tx, owner)
			case "unknown-input":
				owner.Input = nil
				err = managedSave(tx, owner)
			case "native-owner":
				_, err = tx.Exec("DELETE FROM finite_member_ack WHERE assignment_id=?", a.AssignmentID)
				if err == nil {
					_, err = tx.Exec("DELETE FROM finite_members WHERE assignment_id=?", a.AssignmentID)
				}
			case "final":
				_, err = tx.Exec("UPDATE finite_member_ack SET final_digest=? WHERE assignment_id=?", contracts.Hash([]byte("real final")), a.AssignmentID)
			case "candidate-pending", "candidate-rejected", "accepted":
				state := "pending"
				if mode == "candidate-rejected" {
					state = "rejected"
				}
				if mode == "accepted" {
					state = "valid"
				}
				_, err = tx.Exec("INSERT INTO candidates(digest,run_id,unit_id,assignment_id,manifest,output_digest,state) VALUES(?,?,?,?,?,'synthetic',?)", contracts.Hash([]byte(mode)), a.RunID, u, a.AssignmentID, []byte("{}"), state)
				if mode == "accepted" && err == nil {
					_, err = tx.Exec("INSERT INTO acceptances VALUES(?,?,?,?,?)", a.RunID, u, contracts.Hash([]byte(mode)), f.cfg.Validator, encoded(contracts.Verdict{SchemaVersion: 1, Valid: true}))
				}
			case "budget":
				_, err = tx.Exec("UPDATE unit_attempts SET attempts=2 WHERE run_id=? AND unit_id=?", a.RunID, u)
			case "paused":
				_, err = tx.Exec("INSERT INTO target_controls VALUES('run',?,1,'drain','')", a.RunID)
			case "not-ready":
				_, err = tx.Exec("UPDATE run_units SET ready=0 WHERE run_id=? AND unit_id=?", a.RunID, u)
			case "workflow-historical", "workflow-stopped":
				_, err = tx.Exec(workflowSchema)
				if err == nil {
					state := "active"
					stage := int64(2)
					if mode == "workflow-stopped" {
						state = "stopped"
						stage = 1
					}
					_, err = tx.Exec("INSERT INTO workflows(id,revision,state,registration,created_at,current_stage,submitted_units) VALUES('workflow',1,?,?,'synthetic',?,2)", state, []byte("{}"), stage)
				}
				if err == nil {
					_, err = tx.Exec("INSERT INTO workflow_stages VALUES('workflow',1,?,?,'decision','synthetic')", a.RunID, u)
				}
			}
			if err != nil {
				tx.Rollback()
				t.Fatal(err)
			}
			if err = tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if mode != "stale-token" {
				fresh := terminalOverlapRequest(t, f.c, a)
				r.ExpectedInspectionToken = fresh.ExpectedInspectionToken
			}
			switch mode {
			case "wrong-owner":
				r.TerminalFiniteOverlap.Owners[0].AssignmentDigest = contracts.Hash([]byte("wrong"))
			case "stale-token":
				r.ExpectedInspectionToken = contracts.Hash([]byte("stale"))
			case "grant":
				r.GrantAttempts = 1
			case "no-risk-consent":
				r.TerminalFiniteOverlap.AcceptDuplicateExecution = false
			}
			if _, err = f.c.RepairUnit(context.Background(), r); err == nil {
				t.Fatal("unsafe approval accepted")
			}
			if ingressCount(t, f.c, "terminal_finite_overlap") != 0 {
				t.Fatal("failed approval left authority")
			}
		})
	}
}

// A fresh seal must re-evaluate the approved snapshot, not trust its old token.
func TestTerminalFiniteOverlapSealRechecksOriginalBindingAndRetainedState(t *testing.T) {
	for _, mode := range []string{"candidate", "source", "owner-set", "paused", "no-capacity", "transaction-fault"} {
		t.Run(mode, func(t *testing.T) {
			f, owner, env := terminalOverlapFixture(t, false)
			a := *env.Bundle.Members[0].Work.Assignment
			r := terminalOverlapRequest(t, f.c, a)
			if _, err := f.c.RepairUnit(context.Background(), r); err != nil {
				t.Fatal(err)
			}
			var err error
			switch mode {
			case "candidate":
				_, err = f.c.db.Exec("INSERT INTO candidates(digest,run_id,unit_id,assignment_id,manifest,output_digest,state) VALUES(?,?,?,?,?,'synthetic','pending')", contracts.Hash([]byte("late")), a.RunID, a.Units[0].UnitID, a.AssignmentID, []byte("{}"))
			case "source":
				tx, e := f.c.db.Begin()
				if e != nil {
					t.Fatal(e)
				}
				owner.PreparedSource.Digest = contracts.Hash([]byte("changed source"))
				err = managedSave(tx, owner)
				if err == nil {
					err = tx.Commit()
				} else {
					tx.Rollback()
				}
			case "owner-set":
				_, err = f.c.db.Exec("DELETE FROM owners WHERE assignment_id=?", a.AssignmentID)
			case "paused":
				reservationControl(t, f.c, "run", a.RunID, "drain", 0)
			case "no-capacity":
				p := copyFixturePolicy(t, f.cfg.ResourcePolicy)
				p.Revision++
				for i := range p.Hosts {
					if p.Hosts[i].HostID == "cpu-budget" {
						p.Hosts[i].Limits.CPUMilli = p.Hosts[i].Baseline.CPUMilli
					}
				}
				ingressPolicyChange(t, f.c, p)
			case "transaction-fault":
				_, err = f.c.db.Exec("CREATE TRIGGER fail_overlap_issue BEFORE INSERT ON demand_replacements BEGIN SELECT RAISE(ABORT,'synthetic overlap fault'); END")
			}
			if err != nil {
				t.Fatal(err)
			}
			_, err = drNext(t, f, "stale-seal")
			if mode == "owner-set" { // Removal alone may make ordinary ownership-free work
				// eligible; that path is not an overlap and never consumes this approval.
				if err == nil {
					var consumed sql.NullString
					if e := f.c.db.QueryRow("SELECT consumed_assignment FROM terminal_finite_overlap").Scan(&consumed); e != nil || consumed.Valid {
						t.Fatal("stale approval consumed by owner-free issue", e)
					}
				}
			} else if err == nil {
				t.Fatal("stale/failed overlap seal succeeded")
			}
			var consumed sql.NullString
			if e := f.c.db.QueryRow("SELECT consumed_assignment FROM terminal_finite_overlap").Scan(&consumed); e != nil || consumed.Valid {
				t.Fatal("failed/stale seal consumed approval", e)
			}
		})
	}
}
