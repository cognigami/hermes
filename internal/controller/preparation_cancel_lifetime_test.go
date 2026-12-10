package controller

import (
	"context"
	"errors"
	"testing"

	"hermes/internal/contracts"
)

func TestPreparationCancelIntentCancellationAndDetachedOutcome(t *testing.T) {
	for _, when := range []string{"after-intent", "before-finish"} {
		t.Run(when, func(t *testing.T) {
			f, _, request := cancelFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			calls := 0
			f.c.testCommitBoundary = func(operation string, after bool) error {
				if when == "after-intent" && operation == "preparation-upload-cancel-intent" && after {
					cancel()
				}
				if when == "before-finish" && operation == "preparation-upload-cancel-finish" && !after {
					cancel()
				}
				return nil
			}
			result, err := f.c.cancelPreparationUpload(ctx, request, cancelClient(499, &calls))
			f.c.testCommitBoundary = nil
			if when == "after-intent" {
				if !errors.Is(err, context.Canceled) || calls != 0 || result.State != "uncertain" || !result.RemoteEffectUncertain {
					t.Fatal("canceled original context reached effect", result, err, calls)
				}
			} else if err != nil || calls != 1 || !result.CancellationAcknowledged {
				t.Fatal("late cancellation prevented metadata completion", result, err, calls)
			}
			if err = f.c.Close(); err != nil {
				t.Fatal(err)
			}
			replayed, err := cancelPreparationUpload(context.Background(), f.cfg.Root, request, cancelClient(499, &calls))
			if (err != nil) != (replayed.State == "uncertain") || result != replayed {
				t.Fatal("detached finish did not retain observed outcome and exit semantics", result, replayed, err)
			}
			if when == "after-intent" && calls != 0 || when == "before-finish" && calls != 1 {
				t.Fatal("replay resent effect")
			}
		})
	}
}

func TestPreparationCancelOfflineUnresolvedChildRejects(t *testing.T) {
	f, _, request := cancelFixture(t)
	if _, err := f.c.db.Exec("INSERT INTO validator_claims(id,started,resources,instance,exited) VALUES(?,1,?,?,0)", "synthetic-owned-child", encoded(childResources{"validator", "synthetic", contracts.ResourceVector{CPUMilli: 1, MemoryBytes: 1, SpoolBytes: 1}}), f.c.instance); err != nil {
		t.Fatal(err)
	}
	if err := f.c.Close(); err != nil {
		t.Fatal(err)
	}
	calls := 0
	if _, err := cancelPreparationUpload(context.Background(), f.cfg.Root, request, cancelClient(499, &calls)); err == nil || calls != 0 {
		t.Fatal("unresolved owned child admitted offline effect", err)
	}
}
