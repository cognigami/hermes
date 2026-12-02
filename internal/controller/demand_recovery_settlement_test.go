package controller

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// Synthetic canonical metadata lets these tests isolate settlement from the
// independently exercised actual native validation/first-acceptance path.
func drAcceptMembers(t *testing.T, c *Controller, env contracts.FiniteBundleEnvelope, limit int) {
	t.Helper()
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	accepted := 0
	for _, m := range env.Bundle.Members {
		for _, u := range m.Work.Units {
			if limit >= 0 && accepted >= limit {
				break
			}
			candidate := contracts.Candidate{SchemaVersion: 1, UnitID: u.UnitID, SpecDigest: u.SpecDigest, AssignmentID: m.Work.Assignment.AssignmentID, AttemptID: m.Work.Assignment.AssignmentID, Outcome: "success"}
			digest, _ := contracts.Digest(candidate)
			if _, err = tx.Exec("INSERT OR IGNORE INTO candidates(digest,run_id,unit_id,assignment_id,manifest,output_digest,state) VALUES(?,?,?,?,?,'synthetic-canonical','valid')", digest, m.Work.Assignment.RunID, u.UnitID, m.Work.Assignment.AssignmentID, encoded(candidate)); err != nil {
				t.Fatal(err)
			}
			if _, err = tx.Exec("INSERT OR IGNORE INTO acceptances VALUES(?,?,?,?,?)", m.Work.Assignment.RunID, u.UnitID, digest, u.Validator, encoded(contracts.Verdict{SchemaVersion: 1, Valid: true})); err != nil {
				t.Fatal(err)
			}
			if err = acceptReadiness(tx, m.Work.Assignment.RunID, u.UnitID); err != nil {
				t.Fatal(err)
			}
			accepted++
		}
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
}
func drKnownCPU(t *testing.T) *cmFixture {
	t.Helper()
	f := cmNew(t)
	f.correlate.Store(1)
	f.numericStatus.Store(true)
	for step := 0; step < 4; step++ {
		owner, err := cmAdvance(t, f.f.c, f, f.setup, nil)
		if err != nil {
			t.Fatal(err)
		}
		if owner.Execution != nil {
			return f
		}
	}
	t.Fatal("exact known execution not reached")
	return nil
}
func drUnresolved(t *testing.T, c *Controller, id string) {
	t.Helper()
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	owner, err := managedLoad(tx, id)
	if err != nil {
		t.Fatal(err)
	}
	owner.Phase = ManagedUnresolved
	owner.ActiveInstance = ""
	owner.NextDue = time.Now().UTC()
	if err = managedSave(tx, owner); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
}
func TestDemandRecoveryAutomaticCheckpointUnresolvedReadsNeverRepeatEffects(t *testing.T) {
	f := ciNew(t)
	c := f.f.c
	f.numericStatus.Store(true)
	var owner ManagedSession
	for step := 0; step < 4; step++ {
		var err error
		owner, err = cmAdvance(t, c, f.cmFixture, f.setup, nil)
		if err != nil {
			t.Fatal(err)
		}
		if owner.Execution != nil {
			break
		}
	}
	if owner.Execution == nil {
		t.Fatal("original automatic source/input execution not verified")
	}
	drAcceptMembers(t, c, f.env, -1)
	drUnresolved(t, c, owner.ID)
	starts, puts, creates, saves := f.starts.Load(), f.puts.Load(), f.creates.Load(), f.saves.Load()
	if starts == 0 || puts == 0 || creates != 1 || saves != 1 {
		t.Fatal("automatic fixture lacks original real synthetic input effects", starts, puts, creates, saves)
	}
	result, err := c.AdvanceKaggleCPUSession(context.Background(), f.setup, nil)
	if err != nil || result.Phase != ManagedUnresolved || result.ExecutionTerminal {
		t.Fatal("original acknowledged private checkpoint read failed", result, err)
	}
	if f.starts.Load() != starts || f.puts.Load() != puts || f.creates.Load() != creates || f.saves.Load() != saves || f.foreignCallback.Load() {
		t.Fatal("read-only unresolved repeated Start/PUT/Create/Save or invoked foreign callback")
	}
	msDue(t, c, owner.ID)
	claim, action, err := c.managedClaimOwner(context.Background(), fixedCPUPlannedKind, owner.ID)
	if err != nil || action != "observe-redundant" {
		t.Fatal(action, err)
	}
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err = c.managedCPUInputClaim(tx, claim, false); err != nil {
		tx.Rollback()
		t.Fatal("exact current read rejected", err)
	}
	if err = c.managedCPUInputOwner(tx, claim); err == nil {
		tx.Rollback()
		t.Fatal("unresolved gained checkpoint write authority")
	}
	stale := managedOwnerCopy(claim)
	stale.OperationRevision--
	if err = c.managedCPUInputClaim(tx, stale, false); err == nil {
		tx.Rollback()
		t.Fatal("stale read accepted")
	}
	unknown := managedOwnerCopy(claim)
	unknown.Execution = nil
	if err = c.managedCPUInputClaim(tx, unknown, false); err == nil {
		tx.Rollback()
		t.Fatal("unknown/candidate-only read accepted")
	}
	tx.Rollback()
	if _, err = c.managedFinish(context.Background(), claim, nil, nil); err != nil {
		t.Fatal(err)
	}
}

func TestDemandRecoveryUnresolvedAllAcceptedOnlyExactReadonlyStatusCanSettle(t *testing.T) {
	f := drKnownCPU(t)
	c := f.f.c
	drAcceptMembers(t, c, f.env, -1)
	drUnresolved(t, c, f.owner.ID)
	saves := f.saves.Load()
	beforeGets := f.gets.Load()
	owner, err := c.AdvanceKaggleCPUSession(context.Background(), f.setup, func(context.Context, ManagedSession, kaggle.Provider) (ManagedCollectionProgress, error) {
		t.Fatal("redundant unresolved owner collected or advanced unit rights")
		return ManagedCollectionProgress{}, nil
	})
	if err != nil || owner.Phase != ManagedUnresolved || owner.ExecutionTerminal || !owner.SlotHeld || owner.ClosureReason != "" || f.saves.Load() != saves || f.gets.Load() != beforeGets {
		t.Fatal("unqualified numeric status closed/reissued unresolved owner", owner, err)
	}
	// This real TLS protocol response is recognized COMPLETE plus a fresh exact
	// private source/input/v7 correlation. Only now can the typed branch settle.
	f.numericStatus.Store(false)
	msDue(t, c, owner.ID)
	owner, err = c.AdvanceKaggleCPUSession(context.Background(), f.setup, nil)
	if err != nil || owner.Phase != ManagedClosed || owner.ClosureReason != logicalTerminalAllAccepted || !owner.ExecutionTerminal || owner.SlotHeld || owner.CollectionComplete || f.saves.Load() != saves || f.gets.Load() != beforeGets+1 {
		t.Fatal("qualified logical/all-accepted closure missing or fabricated collection", owner, err)
	}
	var evidence, finals, held int
	if err = c.db.QueryRow("SELECT count(*) FROM terminal_evidence WHERE json_extract(manifest,'$.Kind')=?", logicalTerminalAllAccepted).Scan(&evidence); err != nil {
		t.Fatal(err)
	}
	if err = c.db.QueryRow("SELECT count(*) FROM assignments WHERE final IS NOT NULL").Scan(&finals); err != nil {
		t.Fatal(err)
	}
	if err = c.db.QueryRow("SELECT count(*) FROM owners").Scan(&held); err != nil {
		t.Fatal(err)
	}
	if evidence != len(f.env.Bundle.Members) || finals != 0 || held != 0 {
		t.Fatal("typed settlement fabricated final or retained redundant resources", evidence, finals, held)
	}
	for _, m := range f.env.Bundle.Members {
		s, e := c.UnitStatus(context.Background(), m.Work.Assignment.RunID, m.Work.Units[0].UnitID)
		if e != nil || s.AttemptsUsed != 1 || len(s.Owners) != 0 || s.DataLoss {
			t.Fatal("settlement refunded/lost/retained unit", s, e)
		}
	}
	if _, err = c.AdvanceKaggleCPUSession(context.Background(), f.setup, nil); err != ErrManagedUnavailable {
		t.Fatal("closed owner scheduled again", err)
	}
}
func TestDemandRecoveryAlreadyQualifiedTerminalAllAcceptedSettlesBeforeAnyProviderOrPayloadIO(t *testing.T) {
	f := drKnownCPU(t)
	c := f.f.c
	f.numericStatus.Store(false)
	owner, err := cmAdvance(t, c, f, f.setup, nil)
	if err != nil || !owner.ExecutionTerminal || owner.CollectionComplete {
		t.Fatal("qualified terminal fixture", owner, err)
	}
	drAcceptMembers(t, c, f.env, -1)
	drUnresolved(t, c, owner.ID)
	var providerCalls, opens atomic.Int64
	c.store.TestObserveOpen = func(string) { opens.Add(1) }
	owner, err = c.AdvanceKaggleCPUSession(context.Background(), func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		providerCalls.Add(1)
		return kaggle.CPUHTTPConfig{}, errors.New("must not configure provider")
	}, nil)
	if err != nil || owner.Phase != ManagedClosed || owner.CollectionComplete || owner.ClosureReason != logicalTerminalAllAccepted || providerCalls.Load() != 0 || opens.Load() != 0 {
		t.Fatal("metadata settlement used provider/payload or fabricated collection", owner, err, providerCalls.Load(), opens.Load())
	}
}
func TestDemandRecoveryLogicalTerminalWithStillNeededNotebookMemberDoesNotSettle(t *testing.T) {
	f := drKnownCPU(t)
	c := f.f.c
	drAcceptMembers(t, c, f.env, 1)
	f.numericStatus.Store(false)
	owner, err := cmAdvance(t, c, f, f.setup, nil)
	if err != nil || !owner.ExecutionTerminal || owner.Phase == ManagedClosed || owner.ClosureReason != "" {
		t.Fatal("partial needed group was closed", owner, err)
	}
	var evidence int
	if err = c.db.QueryRow("SELECT count(*) FROM terminal_evidence").Scan(&evidence); err != nil || evidence != 0 {
		t.Fatal("partial group terminal evidence", evidence, err)
	}
	drUnresolved(t, c, owner.ID)
	if _, err = c.AdvanceKaggleCPUSession(context.Background(), f.setup, nil); err != ErrManagedUnavailable {
		t.Fatal("unresolved needed group gained new recovery action", err)
	}
}
func TestDemandRecoveryAllAcceptedClosureMemberFaultRollsBackWholeFinish(t *testing.T) {
	f := drKnownCPU(t)
	c := f.f.c
	f.numericStatus.Store(false)
	owner, err := cmAdvance(t, c, f, f.setup, nil)
	if err != nil || !owner.ExecutionTerminal {
		t.Fatal(err)
	}
	drAcceptMembers(t, c, f.env, -1)
	drUnresolved(t, c, owner.ID)
	target := f.env.Bundle.Members[1].Work.Assignment.AssignmentID
	if _, err = c.db.Exec("CREATE TRIGGER fail_redundant BEFORE DELETE ON owners WHEN OLD.assignment_id='" + target + "' BEGIN SELECT RAISE(ABORT,'redundant member fault'); END"); err != nil {
		t.Fatal(err)
	}
	if _, err = c.AdvanceKaggleCPUSession(context.Background(), f.setup, nil); err == nil {
		t.Fatal("member SQL fault hidden")
	}
	var proof, owners int
	if err = c.db.QueryRow("SELECT count(*) FROM terminal_evidence").Scan(&proof); err != nil {
		t.Fatal(err)
	}
	if err = c.db.QueryRow("SELECT count(*) FROM owners").Scan(&owners); err != nil {
		t.Fatal(err)
	}
	actual, err := c.ManagedSession(context.Background(), owner.ID)
	if err != nil || proof != 0 || owners != len(f.env.Bundle.Members) || actual.Phase == ManagedClosed || actual.ClosureReason != "" {
		t.Fatal("partial whole-notebook release committed", proof, owners, actual, err)
	}
}
