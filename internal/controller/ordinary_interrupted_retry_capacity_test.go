package controller

import (
	"context"
	"testing"

	"hermes/internal/controller/kaggle"
)

func TestOrdinaryInterruptedRetryIsolationSealCapIsPerUnitNotGlobalConcurrency(t *testing.T) {
	f := newOrdinaryRetryFixture(t, 2, 2)
	f.finish(t)
	f.observe(t, kaggle.TerminalError, kaggle.NotebookFailureReportedMemory)
	f.configure(t, f.policy(true, 2))
	f.managed.MaxSessions = 5
	target := f.target()
	seen := map[string]bool{}
	for ordinal := int64(1); ordinal <= 2; ordinal++ {
		target.Ordinal = ordinal
		_, bundle := f.seal(t, target)
		if len(bundle.Bundle.Members) != 1 || len(bundle.Bundle.Members[0].Work.Assignment.Units) != 1 || !bundle.Bundle.Members[0].Work.Assignment.Allocation.Exclusive {
			t.Fatal("retry lost its isolated member/unit shape")
		}
		unit := bundle.Bundle.Members[0].Work.Assignment.Units[0].UnitID
		if seen[unit] {
			t.Fatal("same unit acquired a duplicate retry")
		}
		seen[unit] = true
	}
	var held int
	if err := f.f.c.db.QueryRowContext(context.Background(), "SELECT count(*) FROM managed_sessions WHERE slot_held=1 AND provider_kind=?", fixedCPUPlannedKind).Scan(&held); err != nil || held != 2 {
		t.Fatal("per-unit seal cap became a global one-notebook throttle", held, err)
	}
}
