package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func TestStandingCPUDifferentTemplatesShareGlobalFiveHeldSlots(t *testing.T) {
	f := fcNew(t)
	for i := 0; i < 4; i++ {
		fcSubmit(t, f.c, fmt.Sprintf("global-cap-%d", i), nil)
	}
	cfg := ManagedConfig{MaxSessions: 5, WorkersPerSession: 1}
	old := standingCPURequest()
	old.ServiceID = "original-recovery-only-template"
	for ordinal := int64(1); ordinal <= 5; ordinal++ {
		old.Ordinal = ordinal
		owner, err := f.c.IssueStandingKaggleCPU(context.Background(), cfg, old)
		if err != nil {
			t.Fatal("original held slots", ordinal, err)
		}
		if ordinal == 1 {
			bundle, err := f.c.FiniteBundle(context.Background(), owner.BundleID)
			if err != nil {
				t.Fatal(err)
			}
			prepared := cfrPrepare(t, f, owner, bundle)
			// A preserved original submit intent with no exact execution remains
			// charged even when its owner is unresolved; no remote call occurs.
			_, err = f.c.managedFinish(context.Background(), prepared.owner, func(current *ManagedSession) error { current.Phase = ManagedUnresolved; return nil }, kaggle.ErrSubmissionUnresolved)
			if !managedCPUCommittedPending(err) {
				t.Fatal("uncertain original was not retained", err)
			}
		}
	}
	future := standingCPURequest()
	future.ServiceID = "approved-future-instrumented-template"
	future.ConfigurationDigest = contracts.Hash([]byte("different future template"))
	for _, restart := range []bool{false, true} {
		if restart {
			if err := f.c.Close(); err != nil {
				t.Fatal(err)
			}
			var err error
			f.c, err = Open(f.cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err = f.c.ConfigureKaggleCPUPlanning(context.Background(), f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.runtime}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { f.c.Close() })
		}
		if _, err := f.c.IssueStandingKaggleCPU(context.Background(), cfg, future); !errors.Is(err, ErrManagedUnavailable) {
			t.Fatal("future identity gained five extra slots", err)
		}
		var held int
		if err := f.c.db.QueryRow("SELECT count(*) FROM managed_sessions WHERE slot_held=1 AND provider_kind=?", fixedCPUPlannedKind).Scan(&held); err != nil || held != 5 {
			t.Fatal("global five-slot accounting changed", held, err)
		}
		state, err := f.c.StandingKaggleCPUState(context.Background(), future.ServiceID)
		if err != nil || state.LatestOrdinal != 0 {
			t.Fatal("capacity wait consumed future ordinal", err)
		}
	}
}
