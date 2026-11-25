package controller

import (
	"context"
	"hermes/internal/contracts"
	"testing"
)

func TestFixedCPUOrdinaryTypedFailureFloorAndUnknownBackendRemainClosed(t *testing.T) {
	f := fcNew(t)
	fcSubmit(t, f.c, "floor", nil)
	_, bundle := fcPlan(t, f)
	m := bundle.Bundle.Members[0]
	a := *m.Work.Assignment
	digest, _ := contracts.Digest(a.Allocation)
	// Controlled policy-approved synthetic evidence, not a fabricated OS report,
	// process final, hard-limit qualification or permission to retry live work.
	stop := contracts.ResourceStop{Receipt: finiteReceipt(a, "controlled-floor"), Kind: "spool_exhausted", Source: "synthetic_test_event", Phase: "prepare", AllocationDigest: digest, KnownInadequateLimit: a.Allocation.Resources.SpoolBytes, EvidenceReference: "supplied synthetic resource-pressure event"}
	tx, e := f.c.db.Begin()
	if e != nil {
		t.Fatal(e)
	}
	defer tx.Rollback()
	if _, e = f.c.resourceStop(tx, stop); e != nil {
		t.Fatal(e)
	}
	authority, e := fixedCPUForAssignment(tx, a.AssignmentID)
	if e != nil || authority == nil {
		t.Fatal(e)
	}
	small, e := f.c.unitFitsProfile(tx, a.RunID, a.Units[0], authority.Budget.Profiles[0], authority.Budget.Approval, authority.target())
	if e != nil || small {
		t.Fatal("old inadequate allocation remained eligible", e)
	}
	large, e := f.c.unitFitsProfile(tx, a.RunID, a.Units[0], authority.Budget.Profiles[1], authority.Budget.Approval, authority.target())
	if e != nil || !large {
		t.Fatal("ordinary larger allocation floor not reused", e)
	}
	unqualified := stop
	unqualified.RequestID = "unqualified-memory"
	unqualified.Kind = "memory_limit"
	unqualified.Source = "qualified_backend_event"
	unqualified.KnownInadequateLimit = a.Allocation.Resources.MemoryBytes
	if _, e = f.c.resourceStop(tx, unqualified); e == nil {
		t.Fatal("provisioned capacity became hard-memory observation")
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
	if ingressCount(t, f.c, "owners") != 2 || ingressCount(t, f.c, "execution_reports") != 0 {
		t.Fatal("resource event fabricated quiescence or handed off live owners")
	}
	ack, e := f.c.FiniteAcknowledgment(context.Background(), bundle.BundleDigest)
	if e != nil {
		t.Fatal(e)
	}
	for _, member := range ack.Members {
		if member.FinalDigest != "" {
			t.Fatal("floor is not final proof")
		}
	}
}
