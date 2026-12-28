package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

type ordinaryRetryFixture struct {
	f       *fcFixture
	managed ManagedConfig
	source  contracts.StandingCPUPlanRequest
	owner   ManagedSession
	bundle  contracts.FiniteBundleEnvelope
}

func newOrdinaryRetryFixture(t *testing.T, units, attempts int) *ordinaryRetryFixture {
	t.Helper()
	f := fcNew(t)
	f.c.cfg.MaxAttempts = attempts
	f.cfg.MaxAttempts = attempts
	cpuPacketSubmission(t, f.c, "ordinary-retry", units)
	source := standingCPURequest()
	source.MemberLimit = 4
	managed := ManagedConfig{MaxSessions: 8, WorkersPerSession: 4}
	owner, err := f.c.IssueStandingKaggleCPU(context.Background(), managed, source)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := f.c.FiniteBundle(context.Background(), owner.BundleID)
	if err != nil || len(bundle.Bundle.Members) != 1 {
		t.Fatal("original packet", err)
	}
	// Establish supplied synthetic source/input pins and an exact execution
	// through the existing claim/finish fixture before modeling observations.
	// No provider request or notebook/application execution occurs here.
	owner = drPrepared(t, f, owner, bundle)
	return &ordinaryRetryFixture{f, managed, source, owner, bundle}
}

func ordinaryRetrySQL(t *testing.T, c *Controller, query string, args ...any) {
	t.Helper()
	if _, err := c.db.Exec(query, args...); err != nil {
		t.Fatal(err)
	}
}

func ordinaryRetryInterrupted(bundle contracts.FiniteBundleEnvelope) contracts.FiniteFinalInventory {
	member := bundle.Bundle.Members[0]
	inventory := finiteNoStart(bundle, member)
	inventory.Reconciliation.ProcessStarted = true
	inventory.Final.NeverStarted = nil
	for _, unit := range member.Work.Assignment.Units {
		inventory.Reconciliation.Started = append(inventory.Reconciliation.Started, unit.UnitID)
		inventory.Final.Interrupted = append(inventory.Final.Interrupted, unit.UnitID)
	}
	return inventory
}

func (f *ordinaryRetryFixture) finish(t *testing.T) {
	t.Helper()
	if _, err := f.f.c.ImportFiniteFinal(context.Background(), ordinaryRetryInterrupted(f.bundle)); err != nil {
		t.Fatal(err)
	}
}

func (f *ordinaryRetryFixture) policy(isolation bool, cap int) OrdinaryInterruptedRetryPolicy {
	policy := OrdinaryInterruptedRetryPolicy{Enabled: true, Scopes: []OrdinaryInterruptedRetryScope{{ServiceID: f.source.ServiceID, ConfigurationDigest: f.source.ConfigurationDigest, RunIDs: []string{"ordinary-retry"}, MaxTotalAttempts: cap}}}
	if isolation {
		policy.MemoryIsolation = &OrdinaryInterruptedRetryIsolation{ProfileIDs: []string{"synthetic-large"}, MaxIsolatedSealsPerUnit: 1}
	}
	return policy
}

func (f *ordinaryRetryFixture) configure(t *testing.T, policy OrdinaryInterruptedRetryPolicy) {
	t.Helper()
	if err := f.f.c.ConfigureOrdinaryInterruptedRetryPolicy(context.Background(), &policy); err != nil {
		t.Fatal(err)
	}
}

func (f *ordinaryRetryFixture) observe(t *testing.T, status kaggle.TerminalStatus, reason kaggle.NotebookFailureReason) {
	t.Helper()
	// Supplied synthetic metadata models A's already-qualified observation. No
	// provider client or raw provider failure text participates in C fixtures.
	tx, err := f.f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	owner, err := managedLoad(tx, f.owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	owner.terminalStatus, owner.failureReason = status, reason
	owner.ExecutionTerminal, owner.SlotHeld = status != "", status == ""
	owner.terminalObservedAt = time.Time{}
	if status != "" {
		owner.terminalObservedAt = time.Now().UTC().Truncate(time.Millisecond)
	}
	if err = managedSave(tx, owner); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func (f *ordinaryRetryFixture) target() contracts.StandingCPUPlanRequest {
	request := f.source
	request.ServiceID = "new-instrumented-standing-service"
	request.ConfigurationDigest = contracts.Hash([]byte("new separately approved template"))
	request.Ordinal = 1
	return request
}

func (f *ordinaryRetryFixture) seal(t *testing.T, request contracts.StandingCPUPlanRequest) (ManagedSession, contracts.FiniteBundleEnvelope) {
	t.Helper()
	owner, err := f.f.c.IssueStandingKaggleCPU(context.Background(), f.managed, request)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := f.f.c.FiniteBundle(context.Background(), owner.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	return owner, bundle
}

func (f *ordinaryRetryFixture) wait(t *testing.T, request contracts.StandingCPUPlanRequest) {
	t.Helper()
	before := ingressCount(t, f.f.c, "ordinary_interrupted_retry_seals")
	if _, err := f.f.c.IssueStandingKaggleCPU(context.Background(), f.managed, request); !errors.Is(err, ErrFiniteUnavailable) {
		t.Fatal("unsafe retry did not remain unavailable", err)
	}
	if after := ingressCount(t, f.f.c, "ordinary_interrupted_retry_seals"); after != before {
		t.Fatal("wait wrote a C receipt")
	}
}

func TestOrdinaryInterruptedRetryStandingTransactionAndDifferentTarget(t *testing.T) {
	f := newOrdinaryRetryFixture(t, 1, 2)
	f.finish(t)
	f.wait(t, f.target()) // Default disabled, including already imported FINAL.
	policy := f.policy(false, 2)
	f.configure(t, policy)
	// The startup approval is owned, not caller-mutable or hot-reloadable.
	policy.Scopes[0].MaxTotalAttempts = 1
	if err := f.f.c.ConfigureOrdinaryInterruptedRetryPolicy(context.Background(), nil); err == nil {
		t.Fatal("startup policy silently hot reloaded")
	}
	var opens atomic.Int64
	f.f.c.store.TestObserveOpen = func(string) { opens.Add(1) }
	owner, bundle := f.seal(t, f.target())
	original := f.bundle.Bundle.Members[0].Work.Assignment
	retry := bundle.Bundle.Members[0].Work.Assignment
	if retry.AssignmentID == original.AssignmentID || retry.Units[0] != original.Units[0] || retry.Runtime != original.Runtime || owner.WorkersPerSession != 4 || opens.Load() != 0 {
		t.Fatal("retry changed calculation, frozen worker bound, or opened app bytes")
	}
	var source, target, digest string
	var limit, isolated int
	if err := f.f.c.db.QueryRow("SELECT source_assignment,target_service,policy_digest,attempt_limit,isolated FROM ordinary_interrupted_retry_seals WHERE destination_assignment=?", retry.AssignmentID).Scan(&source, &target, &digest, &limit, &isolated); err != nil || source != original.AssignmentID || target != f.target().ServiceID || !ingressDigest(digest) || limit != 2 || isolated != 0 {
		t.Fatal("atomic source-policy receipt", err)
	}
	status, err := f.f.c.UnitStatus(context.Background(), retry.RunID, retry.Units[0].UnitID)
	if err != nil || status.AttemptsUsed != 2 || status.AttemptLimit != 2 || status.OperationalReason != "" || len(status.Owners) != 1 {
		t.Fatal("zero-grant reservation did not preserve charges", status, err)
	}
	retained, err := f.f.c.FiniteBundle(context.Background(), f.owner.BundleID)
	if err != nil || !bytes.Equal(encoded(retained), encoded(f.bundle)) {
		t.Fatal("original sealed bytes changed", err)
	}
}

func TestOrdinaryInterruptedRetryRequiresExactOriginalFacts(t *testing.T) {
	for _, mode := range []string{"service", "configuration", "run", "owner", "missing-final", "missing-charge", "not-interrupted", "changed-spec", "typed-stop", "pending", "validating", "operational_failed", "valid", "rejected", "accepted", "exhausted"} {
		t.Run(mode, func(t *testing.T) {
			f := newOrdinaryRetryFixture(t, 1, 2)
			f.finish(t)
			policy := f.policy(false, 2)
			assignment := *f.bundle.Bundle.Members[0].Work.Assignment
			unit := assignment.Units[0]
			switch mode {
			case "service":
				policy.Scopes[0].ServiceID = "different-original-service"
			case "configuration":
				policy.Scopes[0].ConfigurationDigest = contracts.Hash([]byte("different-original-template"))
			case "run":
				policy.Scopes[0].RunIDs = []string{"different-run"}
			case "owner":
				ordinaryRetrySQL(t, f.f.c, "INSERT INTO owners VALUES(?,?,?)", assignment.RunID, unit.UnitID, assignment.AssignmentID)
			case "missing-final":
				ordinaryRetrySQL(t, f.f.c, "UPDATE assignments SET final=NULL WHERE id=?", assignment.AssignmentID)
				f.observe(t, kaggle.TerminalError, kaggle.NotebookFailureReportedMemory)
			case "missing-charge":
				ordinaryRetrySQL(t, f.f.c, "DELETE FROM assignment_unit_charges WHERE assignment_id=?", assignment.AssignmentID)
			case "not-interrupted":
				report := contracts.FinalReport{Receipt: finiteReceipt(assignment, "synthetic-other-partition"), NeverStarted: []string{unit.UnitID}}
				ordinaryRetrySQL(t, f.f.c, "UPDATE assignments SET final=? WHERE id=?", encoded(report), assignment.AssignmentID)
			case "changed-spec":
				ordinaryRetrySQL(t, f.f.c, "UPDATE definitions SET spec=? WHERE unit_id=?", contracts.Hash([]byte("different-spec")), unit.UnitID)
			case "typed-stop":
				// C must not borrow or reinterpret a typed same-attempt cause.
				ordinaryRetrySQL(t, f.f.c, "UPDATE unit_attempts SET reason='resource: waiting quiescence' WHERE run_id=? AND unit_id=?", assignment.RunID, unit.UnitID)
				// Keep resource recovery's own ownership/quiescence semantics;
				// inspect C directly below rather than asserting typed scheduling.
			case "exhausted":
				ordinaryRetrySQL(t, f.f.c, "UPDATE unit_attempts SET attempts=2 WHERE run_id=? AND unit_id=?", assignment.RunID, unit.UnitID)
			default:
				state := mode
				if mode == "accepted" {
					state = "valid"
				}
				digest := contracts.Hash([]byte("retained-" + mode))
				ordinaryRetrySQL(t, f.f.c, "INSERT INTO candidates(digest,run_id,unit_id,assignment_id,manifest,output_digest,state) VALUES(?,?,?,?,?,?,?)", digest, assignment.RunID, unit.UnitID, assignment.AssignmentID, []byte("{}"), digest, state)
				if mode == "accepted" {
					ordinaryRetrySQL(t, f.f.c, "INSERT INTO acceptances VALUES(?,?,?,?,?)", assignment.RunID, unit.UnitID, digest, "fixture-validator", []byte("{}"))
				}
			}
			f.configure(t, policy)
			if mode == "typed-stop" {
				tx, err := f.f.c.db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				decision, _, err := f.f.c.ordinaryInterruptedRetry(tx, assignment.RunID, unit)
				if err != nil || decision != nil {
					t.Fatal("ordinary policy borrowed typed resource blocker", err)
				}
				return
			}
			f.wait(t, f.target())
		})
	}
}

func TestOrdinaryInterruptedRetryMemoryClassificationAndExclusiveShape(t *testing.T) {
	for _, order := range []string{"observe-first", "final-first", "unknown-isolate", "known-error-missing-reason"} {
		t.Run(order, func(t *testing.T) {
			f := newOrdinaryRetryFixture(t, 3, 2)
			policy := f.policy(true, 2)
			if order == "unknown-isolate" {
				policy.MemoryIsolation.UnknownClassification = "isolate"
			}
			f.configure(t, policy)
			if order == "observe-first" {
				f.observe(t, kaggle.TerminalError, kaggle.NotebookFailureReportedMemory)
			}
			f.finish(t)
			if order == "final-first" || order == "known-error-missing-reason" {
				if order == "known-error-missing-reason" {
					f.observe(t, kaggle.TerminalError, "")
				}
				f.wait(t, f.target())
				status, err := f.f.c.UnitStatus(context.Background(), "ordinary-retry", f.bundle.Bundle.Members[0].Work.Assignment.Units[0].UnitID)
				if err != nil || !strings.Contains(strings.Join(status.Blockers, ";"), "classification") {
					t.Fatal("classification wait hidden", status.Blockers, err)
				}
				f.observe(t, kaggle.TerminalError, kaggle.NotebookFailureReportedMemory)
			}
			_, bundle := f.seal(t, f.target())
			if len(bundle.Bundle.Members) != 1 || len(bundle.Bundle.Members[0].Work.Assignment.Units) != 1 || !bundle.Bundle.Members[0].Work.Assignment.Allocation.Exclusive || bundle.Bundle.Members[0].Work.Assignment.Profile != "synthetic-large" {
				t.Fatal("isolation was not one exclusive unit in one member")
			}
			if ingressCount(t, f.f.c, "resource_failures") != 0 {
				t.Fatal("notebook context fabricated per-member ResourceStop")
			}
		})
	}
}

func TestOrdinaryInterruptedRetryNoStartRefundRetainsPolicyAndSealCap(t *testing.T) {
	for _, cap := range []int{1, 2} {
		t.Run(fmt.Sprint(cap), func(t *testing.T) {
			f := newOrdinaryRetryFixture(t, 1, 2)
			f.finish(t)
			f.observe(t, kaggle.TerminalError, kaggle.NotebookFailureReportedMemory)
			policy := f.policy(true, 2)
			policy.MemoryIsolation.MaxIsolatedSealsPerUnit = cap
			f.configure(t, policy)
			target := f.target()
			for ordinal := 1; ordinal <= cap; ordinal++ {
				target.Ordinal = int64(ordinal)
				_, bundle := f.seal(t, target)
				if _, err := f.f.c.ImportFiniteFinal(context.Background(), finiteNoStart(bundle, bundle.Bundle.Members[0])); err != nil {
					t.Fatal(err)
				}
				var attempts int
				var reason string
				if err := f.f.c.db.QueryRow("SELECT attempts,reason FROM unit_attempts WHERE run_id='ordinary-retry'").Scan(&attempts, &reason); err != nil || attempts != 1 || reason != ordinaryInterruptedReason {
					t.Fatal("C no-start refund silently rearmed shared ordinary scheduling", attempts, reason, err)
				}
			}
			target.Ordinal++
			f.wait(t, target)
			if count := ingressCount(t, f.f.c, "ordinary_interrupted_retry_seals"); count != cap {
				t.Fatal("isolated cap did not count committed seals", count)
			}
		})
	}
}

func TestOrdinaryInterruptedRetryRestartPinsAndExplicitLegacyCap(t *testing.T) {
	for _, mode := range []string{"known-stricter", "legacy-explicit-cap", "disabled", "current-stricter"} {
		t.Run(mode, func(t *testing.T) {
			f := newOrdinaryRetryFixture(t, 1, 2)
			f.finish(t)
			if mode == "legacy-explicit-cap" {
				ordinaryRetrySQL(t, f.f.c, "DELETE FROM ordinary_retry_original_bases")
			}
			if mode == "known-stricter" {
				ordinaryRetrySQL(t, f.f.c, "UPDATE unit_attempts SET attempts=2 WHERE run_id='ordinary-retry'")
				f.f.cfg.MaxAttempts = 3
			}
			if mode == "current-stricter" {
				f.f.cfg.MaxAttempts = 1
			}
			if err := f.f.c.Close(); err != nil {
				t.Fatal(err)
			}
			f.f.c = ingressOpen(t, f.f.cfg)
			if err := f.f.c.ConfigureKaggleCPUPlanning(context.Background(), f.f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.f.runtime}); err != nil {
				t.Fatal(err)
			}
			if mode != "disabled" {
				cap := 3
				if mode == "legacy-explicit-cap" {
					cap = 2 // Explicit restrictive release, not historical attestation.
				}
				policy := f.policy(false, cap)
				f.configure(t, policy)
			}
			// Original cache replay remains valid without C approval and cannot
			// rewrite original windows, member bytes or effective counters.
			replayed, err := f.f.c.IssueStandingKaggleCPU(context.Background(), f.managed, f.source)
			if err != nil || replayed.ID != f.owner.ID {
				t.Fatal("restart changed original standing replay", err)
			}
			if mode == "legacy-explicit-cap" {
				f.seal(t, f.target())
			} else {
				f.wait(t, f.target())
			}
		})
	}
}

func TestOrdinaryInterruptedRetryAtomicReceiptAndConcurrentReplay(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprint(committed), func(t *testing.T) {
			f := newOrdinaryRetryFixture(t, 1, 2)
			f.finish(t)
			f.configure(t, f.policy(false, 2))
			fault := errors.New("synthetic lost C reservation outcome")
			f.f.c.testCommitBoundary = func(operation string, after bool) error {
				if operation == "request" && after == committed {
					return fault
				}
				return nil
			}
			if _, err := f.f.c.IssueStandingKaggleCPU(context.Background(), f.managed, f.target()); !errors.Is(err, fault) {
				t.Fatal("commit seam", err)
			}
			f.f.c.testCommitBoundary = nil
			want := 0
			if committed {
				want = 1
			}
			if count := ingressCount(t, f.f.c, "ordinary_interrupted_retry_seals"); count != want {
				t.Fatal("receipt escaped reservation transaction", count)
			}
			var wg sync.WaitGroup
			owners := make(chan ManagedSession, 2)
			errorsOut := make(chan error, 2)
			for i := 0; i < 2; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					owner, err := f.f.c.IssueStandingKaggleCPU(context.Background(), f.managed, f.target())
					owners <- owner
					errorsOut <- err
				}()
			}
			wg.Wait()
			first, second := <-owners, <-owners
			if a, b := <-errorsOut, <-errorsOut; a != nil || b != nil || first.ID == "" || first.ID != second.ID || ingressCount(t, f.f.c, "ordinary_interrupted_retry_seals") != 1 {
				t.Fatal("concurrent/lost-ACK replay issued duplicate C work", a, b)
			}
		})
	}
}

func TestOrdinaryInterruptedRetryDoesNotPinRefundedHistoryAsFirstIssuance(t *testing.T) {
	f := newOrdinaryRetryFixture(t, 1, 2)
	ordinaryRetrySQL(t, f.f.c, "DELETE FROM ordinary_retry_original_bases") // Legacy unknown fixture.
	if _, err := f.f.c.ImportFiniteFinal(context.Background(), finiteNoStart(f.bundle, f.bundle.Bundle.Members[0])); err != nil {
		t.Fatal(err)
	}
	f.seal(t, f.target()) // Ordinary never-started retry remains unchanged.
	if ingressCount(t, f.f.c, "ordinary_retry_original_bases") != 0 || ingressCount(t, f.f.c, "ordinary_interrupted_retry_seals") != 0 {
		t.Fatal("refunded historical attempt manufactured an original base or C authority")
	}
}

func TestOrdinaryInterruptedRetryDirectPlanCannotConsumeStandingPolicy(t *testing.T) {
	f := newOrdinaryRetryFixture(t, 1, 2)
	f.finish(t)
	f.configure(t, f.policy(false, 2))
	request := f.f.request
	request.RequestID, request.BundleID = "direct-C-not-approved", "direct-C-not-approved"
	if _, err := f.f.c.CreateKaggleCPUSession(context.Background(), f.managed, request); !errors.Is(err, ErrFiniteUnavailable) {
		t.Fatal("direct plan borrowed standing C authority", err)
	}
}
