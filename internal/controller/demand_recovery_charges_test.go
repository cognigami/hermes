package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func TestDemandRecoveryLateDomainRejectionCannotHideBehindNewerResourceBackoff(t *testing.T) {
	for _, rejected := range []bool{false, true} {
		name := "before-domain-rejection"
		if rejected {
			name = "late-domain-rejection"
		}
		t.Run(name, func(t *testing.T) {
			f, owner, env := drGraph(t)
			f.c.cfg.MaxAttempts = 3
			drCollect(t, f, owner, &kaggle.CPUHTTPError{Status: 429})
			d, err := drNext(t, f, "domain-D")
			if err != nil {
				t.Fatal(err)
			}
			denv, err := f.c.FiniteBundle(context.Background(), d.BundleID)
			if err != nil {
				t.Fatal(err)
			}
			replacement := denv.Bundle.Members[0].Work.Assignment
			inventory := finiteNoStart(denv, denv.Bundle.Members[0])
			digest, _ := contracts.Digest(replacement.Allocation)
			inventory.ResourceStop = &contracts.ResourceStop{Receipt: finiteReceipt(*replacement, "D-memory"), Kind: "memory_limit", Source: "synthetic_test_event", Phase: "prepare", AllocationDigest: digest, KnownInadequateLimit: replacement.Allocation.Resources.MemoryBytes, EvidenceReference: "controlled original D pressure"}
			if _, err = f.c.ImportFiniteFinal(context.Background(), inventory); err != nil {
				t.Fatal(err)
			}
			a := env.Bundle.Members[0].Work.Assignment
			if rejected {
				candidate, _ := singleCandidate(*a, env.Bundle.Members[0].Work.Units[0])
				candidateDigest, _ := contracts.Digest(candidate)
				if _, err = f.c.db.Exec("INSERT INTO candidates(digest,run_id,unit_id,assignment_id,manifest,output_digest,state,reason) VALUES(?,?,?,?,?,'late-domain-negative','rejected','controlled validator valid:false')", candidateDigest, a.RunID, a.Units[0].UnitID, a.AssignmentID, encoded(candidate)); err != nil {
					t.Fatal(err)
				}
			}
			// Wait for the actual resource backoff, not readiness: an ordinary
			// rejected candidate now blocks both owned and ownerless eligibility.
			var after string
			if err = f.c.db.QueryRow("SELECT next_after FROM resource_failures WHERE assignment_id=?", replacement.AssignmentID).Scan(&after); err != nil {
				t.Fatal(err)
			}
			bound, err := time.Parse(time.RFC3339Nano, after)
			if err != nil {
				t.Fatal(err)
			}
			if wait := time.Until(bound); wait > 0 {
				if wait > time.Second {
					t.Fatal("fixture backoff exceeded expected bound")
				}
				timer := time.NewTimer(wait)
				defer timer.Stop()
				<-timer.C
			}
			tx, err := f.c.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			ready, err := f.c.resourceReady(tx, a.RunID, a.Units[0].UnitID)
			tx.Rollback()
			if err != nil || ready == rejected {
				t.Fatal("incorrect ordinary rejection/resource eligibility", ready, err)
			}
			e, err := drNext(t, f, "domain-E")
			if rejected {
				if !errors.Is(err, ErrFiniteUnavailable) {
					t.Fatal("domain-rejected A granted new E through resource backoff", e, err)
				}
			} else {
				if err != nil {
					t.Fatal("paired pre-rejection recovery control", err)
				}
				eenv, err := f.c.FiniteBundle(context.Background(), e.BundleID)
				if err != nil {
					t.Fatal(err)
				}
				if eenv.Bundle.Members[0].Work.Assignment.Allocation.Resources.MemoryBytes <= replacement.Allocation.Resources.MemoryBytes {
					t.Fatal("control did not use actual sufficient larger approved profile")
				}
			}
		})
	}
}

func TestDemandRecoveryLegacySingleOwnerMigrationAndLateResourceCauseStayAssignmentBound(t *testing.T) {
	f, owner, env := drGraph(t)
	drCollect(t, f, owner, &kaggle.CPUHTTPError{Status: 429})
	// Reconstruct the immediately preceding single-owner schema and absence of
	// reservation charge snapshots. The original assignment/used/history remain.
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		"ALTER TABLE owners RENAME TO overlap_owners",
		"CREATE TABLE owners(run_id TEXT NOT NULL,unit_id TEXT NOT NULL,assignment_id TEXT NOT NULL REFERENCES assignments(id),PRIMARY KEY(run_id,unit_id),FOREIGN KEY(run_id,unit_id) REFERENCES run_units(run_id,unit_id))",
		"INSERT INTO owners SELECT run_id,unit_id,assignment_id FROM overlap_owners",
		"DROP TABLE overlap_owners",
		"DELETE FROM assignment_unit_charges",
	} {
		if _, err = tx.Exec(statement); err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	f.c = ingressOpen(t, f.cfg)
	if err = f.c.ConfigureKaggleCPUPlanning(context.Background(), f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.runtime}); err != nil {
		t.Fatal(err)
	}
	d, err := drNext(t, f, "legacy-replacement")
	if err != nil {
		t.Fatal("migrated owned unit could not admit accounted replacement", err)
	}
	denv, err := f.c.FiniteBundle(context.Background(), d.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	a := env.Bundle.Members[0].Work.Assignment
	replacement := denv.Bundle.Members[0].Work.Assignment
	var originalSnapshot, newSnapshot int
	if err = f.c.db.QueryRow("SELECT used_at_issue FROM assignment_unit_charges WHERE assignment_id=?", a.AssignmentID).Scan(&originalSnapshot); err != nil {
		t.Fatal(err)
	}
	if err = f.c.db.QueryRow("SELECT used_at_issue FROM assignment_unit_charges WHERE assignment_id=?", replacement.AssignmentID).Scan(&newSnapshot); err != nil {
		t.Fatal(err)
	}
	if originalSnapshot != 1 || newSnapshot != 2 {
		t.Fatal("legacy A identity frozen after D changed aggregate", originalSnapshot, newSnapshot)
	}
	// A late positively qualified original preparation failure must retain A's
	// original charge and evidence, not use/refund/retire the newer D reservation.
	inventory := finiteNoStart(env, env.Bundle.Members[0])
	digest, _ := contracts.Digest(a.Allocation)
	inventory.ResourceStop = &contracts.ResourceStop{Receipt: finiteReceipt(*a, "late-A-resource"), Kind: "spool_exhausted", Source: "synthetic_test_event", Phase: "prepare", AllocationDigest: digest, KnownInadequateLimit: a.Allocation.Resources.SpoolBytes, EvidenceReference: "controlled original A event"}
	if _, err = f.c.ImportFiniteFinal(context.Background(), inventory); err != nil {
		t.Fatal(err)
	}
	var evidenceAttempt int
	if err = f.c.db.QueryRow("SELECT attempt_no FROM resource_failures WHERE assignment_id=?", a.AssignmentID).Scan(&evidenceAttempt); err != nil || evidenceAttempt != originalSnapshot {
		t.Fatal("late A cause rebound to D aggregate", evidenceAttempt, err)
	}
	status, err := f.c.UnitStatus(context.Background(), a.RunID, a.Units[0].UnitID)
	if err != nil || status.AttemptsUsed != 2 || len(status.Owners) != 1 || status.Owners[0].AssignmentID != replacement.AssignmentID || status.OperationalReason != "" || status.DataLoss {
		t.Fatal("late A resource/final mutated D accounting or status", status, err)
	}
}
