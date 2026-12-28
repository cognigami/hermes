package controller

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func TestOrdinaryInterruptedRetryPolicyStrictBounds(t *testing.T) {
	valid := OrdinaryInterruptedRetryPolicy{Enabled: true, Scopes: []OrdinaryInterruptedRetryScope{{ServiceID: "original-service", ConfigurationDigest: contracts.Hash([]byte("original-config")), MaxTotalAttempts: 2}}}
	for _, mode := range []string{"disabled-approvals", "no-scopes", "too-many-scopes", "duplicate-scope", "bad-digest", "empty-service", "zero-cap", "large-cap", "duplicate-run", "null-profile-list", "nonpositive-seal-cap", "unknown-classification"} {
		t.Run(mode, func(t *testing.T) {
			var policy OrdinaryInterruptedRetryPolicy
			if err := contracts.Decode(bytes.NewReader(encoded(valid)), &policy); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "disabled-approvals":
				policy.Enabled = false
			case "no-scopes":
				policy.Scopes = nil
			case "too-many-scopes":
				policy.Scopes = make([]OrdinaryInterruptedRetryScope, 65)
			case "duplicate-scope":
				policy.Scopes = append(policy.Scopes, policy.Scopes[0])
			case "bad-digest":
				policy.Scopes[0].ConfigurationDigest = "not-a-digest"
			case "empty-service":
				policy.Scopes[0].ServiceID = ""
			case "zero-cap":
				policy.Scopes[0].MaxTotalAttempts = 0
			case "large-cap":
				policy.Scopes[0].MaxTotalAttempts = 65
			case "duplicate-run":
				policy.Scopes[0].RunIDs = []string{"run", "run"}
			case "null-profile-list":
				policy.MemoryIsolation = &OrdinaryInterruptedRetryIsolation{MaxIsolatedSealsPerUnit: 1}
			case "nonpositive-seal-cap":
				policy.MemoryIsolation = &OrdinaryInterruptedRetryIsolation{ProfileIDs: []string{"synthetic-large"}}
			case "unknown-classification":
				policy.MemoryIsolation = &OrdinaryInterruptedRetryIsolation{ProfileIDs: []string{"synthetic-large"}, MaxIsolatedSealsPerUnit: 1, UnknownClassification: "shared-fallback"}
			}
			if err := policy.Validate(); err == nil {
				t.Fatal("unsafe local standing policy accepted")
			}
		})
	}
	for _, raw := range []string{"null", "{}", `{"enabled":null}`, `{"enabled":true,"enabled":false}`, `{"enabled":false,"provider_retry":true}`, `{"enabled":false,"memory_isolation":null}`} {
		var policy OrdinaryInterruptedRetryPolicy
		if err := contracts.Decode(strings.NewReader(raw), &policy); err == nil {
			t.Fatal("malformed/null policy accepted", raw)
		}
	}
	f := newOrdinaryRetryFixture(t, 1, 2)
	policy := f.policy(true, 2)
	policy.MemoryIsolation.ProfileIDs = []string{"synthetic-local"} // Approved, but NOT exclusive.
	if err := f.f.c.ConfigureOrdinaryInterruptedRetryPolicy(context.Background(), &policy); err == nil {
		t.Fatal("local policy created exclusive resource authority")
	}
}

func TestOrdinaryInterruptedRetryNoFitNeverFallsBackShared(t *testing.T) {
	f := newOrdinaryRetryFixture(t, 1, 2)
	f.finish(t)
	f.observe(t, kaggle.TerminalError, kaggle.NotebookFailureReportedMemory)
	f.configure(t, f.policy(true, 2))
	policy := copyFixturePolicy(t, f.f.cfg.ResourcePolicy)
	policy.Revision++
	for i := range policy.Hosts {
		if policy.Hosts[i].HostID == "cpu-budget" {
			policy.Hosts[i].Limits.MemoryBytes = 128 << 20 // Shared fits; approved isolation does not.
		}
	}
	ingressPolicyChange(t, f.f.c, policy)
	f.wait(t, f.target())
	unit := f.bundle.Bundle.Members[0].Work.Assignment.Units[0]
	status, err := f.f.c.UnitStatus(context.Background(), "ordinary-retry", unit.UnitID)
	if err != nil || !strings.Contains(strings.Join(status.Blockers, ";"), "no approved retry profile fits") {
		t.Fatal("no-fit reason hidden", status.Blockers, err)
	}
	cpuPacketSubmission(t, f.f.c, "independent-ordinary-work", 1)
	_, bundle := f.seal(t, f.target())
	if bundle.Bundle.Members[0].Work.Assignment.RunID != "independent-ordinary-work" || bundle.Bundle.Members[0].Work.Assignment.Allocation.Exclusive || ingressCount(t, f.f.c, "ordinary_interrupted_retry_seals") != 0 {
		t.Fatal("isolated no-fit either blocked independent work or fell back shared")
	}
}

func TestOrdinaryInterruptedRetryUnspecifiedNotebookReasonIsNotTypedOOM(t *testing.T) {
	for _, mode := range []string{"default-hold", "hold", "isolate", "no-isolation", "complete", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			f := newOrdinaryRetryFixture(t, 2, 2)
			inventory := ordinaryRetryInterrupted(f.bundle)
			inventory.Final.OperationalReason = "synthetic arbitrary OOM wording is not typed evidence"
			if _, err := f.f.c.ImportFiniteFinal(context.Background(), inventory); err != nil {
				t.Fatal(err)
			}
			status, reason := kaggle.TerminalError, kaggle.NotebookFailureUnspecified
			switch mode {
			case "complete":
				status, reason = kaggle.TerminalComplete, ""
			case "cancel":
				status, reason = kaggle.TerminalCancelAcknowledged, ""
			}
			f.observe(t, status, reason)
			policy := f.policy(mode != "no-isolation", 2)
			if mode == "hold" || mode == "isolate" {
				policy.MemoryIsolation.UnknownClassification = mode
			}
			f.configure(t, policy)
			if mode == "default-hold" || mode == "hold" {
				f.wait(t, f.target())
				unit := f.bundle.Bundle.Members[0].Work.Assignment.Units[0]
				inspection, err := f.f.c.UnitStatus(context.Background(), "ordinary-retry", unit.UnitID)
				if err != nil || !strings.Contains(strings.Join(inspection.Blockers, ";"), "classification") {
					t.Fatal("unspecified ERROR was treated as non-memory classification", inspection.Blockers, err)
				}
			} else {
				_, bundle := f.seal(t, f.target())
				assignment := bundle.Bundle.Members[0].Work.Assignment
				if mode == "isolate" {
					if len(bundle.Bundle.Members) != 1 || len(assignment.Units) != 1 || !assignment.Allocation.Exclusive || assignment.Profile != "synthetic-large" {
						t.Fatal("unspecified ERROR escaped conservative one-unit/one-member isolation")
					}
				} else if assignment.Allocation.Exclusive {
					t.Fatal("ordinary route changed without a memory/unknown isolation requirement")
				}
			}
			original, err := f.f.c.ManagedSession(context.Background(), f.owner.ID)
			if err != nil || original.failureReason != reason || original.terminalStatus != status || ingressCount(t, f.f.c, "resource_failures") != 0 {
				t.Fatal("conservative policy fabricated a memory enum or typed per-member resource proof", err)
			}
		})
	}
}

func ordinaryRetryRetirePreSubmit(t *testing.T, f *ordinaryRetryFixture, owner ManagedSession, bundle contracts.FiniteBundleEnvelope) {
	t.Helper()
	tx, err := f.f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	current, err := managedLoad(tx, owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	current.ActiveInstance, current.OperationRevision = f.f.c.instance, 1
	if err = managedSave(tx, current); err != nil {
		t.Fatal(err)
	}
	plan := kaggle.StagePlan{Key: current.StageKey, Bundle: bundle, WorkersPerSession: current.WorkersPerSession}
	if err = f.f.c.retireCPUPreSubmit(tx, &current, plan, cpuOperatorAbandonedPreSubmit); err != nil {
		t.Fatal(err)
	}
	current.ActiveInstance = ""
	if err = managedSave(tx, current); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestOrdinaryInterruptedRetryOtherExactRefundsPreservePolicyGate(t *testing.T) {
	for _, retirement := range []string{"pre-submit", "clean-refusal"} {
		for _, disabled := range []bool{false, true} {
			t.Run(retirement+"-disabled-"+map[bool]string{false: "no", true: "yes"}[disabled], func(t *testing.T) {
				f := newOrdinaryRetryFixture(t, 1, 2)
				f.finish(t)
				f.observe(t, kaggle.TerminalError, kaggle.NotebookFailureReportedMemory)
				f.configure(t, f.policy(true, 2))
				owner, bundle := f.seal(t, f.target())
				if retirement == "pre-submit" {
					ordinaryRetryRetirePreSubmit(t, f, owner, bundle)
				} else {
					// Existing supplied-synthetic source/claim fixture; no provider
					// or notebook execution. Exercise the REAL refusal transaction.
					prepared := cfrPrepare(t, f.f, owner, bundle)
					if _, err := cfrCommit(t, f.f.c, prepared.owner, prepared.plan, prepared.result); err != nil {
						t.Fatal(err)
					}
				}
				if disabled {
					if err := f.f.c.Close(); err != nil {
						t.Fatal(err)
					}
					f.f.c = ingressOpen(t, f.f.cfg) // No C startup policy restored.
				}
				unit := bundle.Bundle.Members[0].Work.Assignment.Units[0]
				tx, err := f.f.c.db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				ready, err := f.f.c.resourceReady(tx, "ordinary-retry", unit.UnitID)
				if err != nil || ready {
					t.Fatal("exact refunded C destination escaped into ordinary/shared admission", err)
				}
				decision, blocker, err := f.f.c.ordinaryInterruptedRetry(tx, "ordinary-retry", unit)
				want := "seal cap"
				if disabled {
					want = "disabled"
				}
				if err != nil || decision != nil || !strings.Contains(blocker, want) {
					t.Fatal("refund re-armed policy or cap", blocker, err)
				}
				if count := ordinaryRetryCountThroughTx(t, tx, "ordinary_interrupted_retry_seals"); count != 1 {
					t.Fatal("refund erased C seal history", count)
				}
			})
		}
	}
}

func ordinaryRetryCountThroughTx(t *testing.T, tx *sql.Tx, table string) int {
	t.Helper()
	var count int
	if err := tx.QueryRow("SELECT count(*) FROM " + table).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func TestOrdinaryInterruptedRetryOfflineSchemaProofNeverMigrates(t *testing.T) {
	for _, table := range []string{"ordinary_retry_original_bases", "ordinary_interrupted_retry_seals"} {
		t.Run(table, func(t *testing.T) {
			f := newOrdinaryRetryFixture(t, 1, 2)
			tx, err := f.f.c.db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
			if err != nil {
				t.Fatal(err)
			}
			if err = preparationSchema(context.Background(), tx); err != nil {
				t.Fatal("current schema not recognized", err)
			}
			tx.Rollback()
			ordinaryRetrySQL(t, f.f.c, "DROP TABLE "+table)
			tx, err = f.f.c.db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
			if err != nil {
				t.Fatal(err)
			}
			if err = preparationSchema(context.Background(), tx); err == nil {
				t.Fatal("offline recovery accepted missing C refund metadata")
			}
			var exists int
			if err = tx.QueryRow("SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?", table).Scan(&exists); err != nil || exists != 0 {
				t.Fatal("offline schema proof initialized/migrated C tables", err)
			}
			tx.Rollback()
		})
	}
}

func TestOrdinaryInterruptedRetryFinalRefundDisabledOnRestartKeepsReplay(t *testing.T) {
	f := newOrdinaryRetryFixture(t, 1, 2)
	f.finish(t)
	f.observe(t, kaggle.TerminalError, kaggle.NotebookFailureReportedMemory)
	policy := f.policy(true, 2)
	policy.MemoryIsolation.MaxIsolatedSealsPerUnit = 2
	f.configure(t, policy)
	target := f.target()
	owner, bundle := f.seal(t, target)
	if _, err := f.f.c.ImportFiniteFinal(context.Background(), finiteNoStart(bundle, bundle.Bundle.Members[0])); err != nil {
		t.Fatal(err)
	}
	if err := f.f.c.Close(); err != nil {
		t.Fatal(err)
	}
	f.f.c = ingressOpen(t, f.f.cfg)
	if err := f.f.c.ConfigureKaggleCPUPlanning(context.Background(), f.f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.f.runtime}); err != nil {
		t.Fatal(err)
	}
	replayed, err := f.f.c.IssueStandingKaggleCPU(context.Background(), f.managed, target)
	if err != nil || replayed.ID != owner.ID {
		t.Fatal("disabled C policy revoked already sealed replay", err)
	}
	retained, err := f.f.c.FiniteBundle(context.Background(), owner.BundleID)
	if err != nil || !bytes.Equal(encoded(bundle), encoded(retained)) {
		t.Fatal("disabled C policy rewrote issued bytes", err)
	}
	target.Ordinal++
	f.wait(t, target)
}

func TestOrdinaryInterruptedRetryCapOnlyRestrictsExistingExplicitExtras(t *testing.T) {
	for _, cap := range []int{2, 3} {
		t.Run(fmt.Sprint(cap), func(t *testing.T) {
			f := newOrdinaryRetryFixture(t, 1, 2)
			f.finish(t)
			unit := f.bundle.Bundle.Members[0].Work.Assignment.Units[0]
			// Existing independently authorized extra in this synthetic root;
			// C neither inserts nor increments this grant.
			ordinaryRetrySQL(t, f.f.c, "INSERT INTO unit_operational_overrides VALUES(?,?,1,0,0,0,0)", "ordinary-retry", unit.UnitID)
			policy := f.policy(false, cap)
			target := f.target()
			policy.Scopes = append(policy.Scopes, OrdinaryInterruptedRetryScope{ServiceID: target.ServiceID, ConfigurationDigest: target.ConfigurationDigest, RunIDs: []string{"ordinary-retry"}, MaxTotalAttempts: cap})
			f.configure(t, policy)
			for attempt := 2; attempt <= cap; attempt++ {
				target.Ordinal = int64(attempt - 1)
				_, bundle := f.seal(t, target)
				if _, err := f.f.c.ImportFiniteFinal(context.Background(), ordinaryRetryInterrupted(bundle)); err != nil {
					t.Fatal(err)
				}
			}
			target.Ordinal++
			f.wait(t, target)
			var extra, base int
			if err := f.f.c.db.QueryRow("SELECT extra_attempts FROM unit_operational_overrides WHERE run_id='ordinary-retry' AND unit_id=?", unit.UnitID).Scan(&extra); err != nil || extra != 1 {
				t.Fatal("C changed existing grant", extra, err)
			}
			if err := f.f.c.db.QueryRow("SELECT original_base FROM ordinary_retry_original_bases WHERE run_id='ordinary-retry' AND unit_id=?", unit.UnitID).Scan(&base); err != nil || base != 2 {
				t.Fatal("C changed original base pin", base, err)
			}
		})
	}
}
