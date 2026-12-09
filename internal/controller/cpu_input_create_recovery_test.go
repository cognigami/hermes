package controller

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func ciReopenOriginal(t *testing.T, f *ciFixture) {
	t.Helper()
	if err := f.f.c.Close(); err != nil {
		t.Fatal(err)
	}
	var err error
	f.f.c, err = Open(f.f.cfg)
	if err != nil {
		t.Fatal(err)
	}
}

func ciUnknownCreate(t *testing.T, f *ciFixture) kaggle.CPUInputCheckpoint {
	t.Helper()
	f.failure.Store(3) // Create's effect may have committed despite its lost/error reply.
	owner, err := f.advance(t, f.setup)
	var ordinary *managedOperationError
	if !errors.Is(err, kaggle.ErrCPUInputUnresolved) || !errors.As(err, &ordinary) || owner.Phase != ManagedStaging || owner.PreparedSource != nil || owner.Input != nil || f.inspections.Load() != 0 || f.saves.Load() != 0 {
		t.Fatal("unknown Create did not preserve unresolved original staging", err)
	}
	state := ciReadCheckpoint(t, f.f.c, owner.ID)
	if !state.DatasetCreateStarted || state.CreateAcknowledged || state.Dataset != f.dataset || state.Validate(f.manifest) != nil {
		t.Fatal("unknown Create checkpoint lost original validated intent")
	}
	for _, upload := range state.Uploads {
		if !upload.Started || !upload.Complete || upload.Token == "" || upload.CreateURL == "" {
			t.Fatal("unknown Create requires full durable original upload handles/completion")
		}
	}
	f.failure.Store(0)
	return state
}

func TestAutomaticCPUInputUnknownCreateReadinessSurvivesTwoRestartsAndBindsSource(t *testing.T) {
	f := ciNew(t)
	before, err := f.f.c.FiniteBundle(context.Background(), f.owner.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint := ciUnknownCreate(t, f)
	starts, puts, creates := f.starts.Load(), f.puts.Load(), f.creates.Load()
	ciReopenOriginal(t, f)
	owner, err := f.advance(t, f.setup)
	wantInput := kaggle.Ref{Owner: f.dataset.Owner, Slug: f.dataset.Slug, Version: 1, Private: true}
	if err != nil || owner.Phase != ManagedStaged || owner.Input == nil || *owner.Input != wantInput || owner.PreparedSource != nil || f.saves.Load() != 0 || f.inspections.Load() != 3 {
		t.Fatal("fresh original-root claim did not retain full metadata readiness before source pin", err)
	}
	if !reflect.DeepEqual(checkpoint, ciReadCheckpoint(t, f.f.c, owner.ID)) {
		t.Fatal("readiness fabricated a Create ACK or rewrote private checkpoint")
	}
	ciReopenOriginal(t, f) // Ready phase/input, not Create ACK, must survive until the binder.
	persisted, err := f.f.c.ManagedSession(context.Background(), owner.ID)
	if err != nil || persisted.Phase != ManagedStaged || persisted.Input == nil || *persisted.Input != wantInput || persisted.PreparedSource != nil {
		t.Fatal("Ready/input was not durable across the second restart", err)
	}
	owner, err = f.advance(t, f.setup)
	if err != nil || owner.Phase != ManagedRunning || owner.PreparedSource == nil || owner.Execution == nil || f.saves.Load() != 1 || f.foreignCallback.Load() {
		t.Fatal("protected automatic binder did not prepare/pin original input before one Save", err)
	}
	originalSource := *owner.PreparedSource
	f.mu.Lock()
	savedSource := f.savedSource
	f.mu.Unlock()
	if originalSource.Digest != contracts.Hash([]byte(savedSource)) || originalSource.Size != int64(len(savedSource)) {
		t.Fatal("submitted source did not match its durable exact source pin")
	}
	if owner.ID != f.owner.ID || owner.StageKey != f.owner.StageKey || owner.SubmissionKey != f.owner.SubmissionKey || owner.BundleID != f.owner.BundleID || owner.BundleDigest != f.owner.BundleDigest {
		t.Fatal("recovery changed original owner/request/bundle/step identities")
	}
	after, err := f.f.c.FiniteBundle(context.Background(), owner.BundleID)
	if err != nil || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(checkpoint, ciReadCheckpoint(t, f.f.c, owner.ID)) {
		t.Fatal("recovery renewed assignment/attempt/deadline rights or discarded private history", err)
	}
	if starts != int64(len(f.manifest.Files)) || puts != starts || creates != 1 || f.starts.Load() != starts || f.puts.Load() != puts || f.creates.Load() != creates || f.inspections.Load() != 3 {
		t.Fatal("post-stage binding repeated upload/create/inspection rather than using protected readiness")
	}
	ciReopenOriginal(t, f)
	owner, err = f.advance(t, f.setup)
	if err != nil || owner.PreparedSource == nil || *owner.PreparedSource != originalSource || f.saves.Load() != 1 || f.creates.Load() != creates || f.starts.Load() != starts || f.puts.Load() != puts {
		t.Fatal("subsequent recovery regenerated source or repeated original effects", err)
	}
}

func TestAutomaticCPUInputUnknownCreateInputHintCannotAuthorizeSourceBeforeReady(t *testing.T) {
	for _, mode := range []string{"version-status", "inventory"} {
		t.Run(mode, func(t *testing.T) {
			f := ciNew(t)
			checkpoint := ciUnknownCreate(t, f)
			ciReopenOriginal(t, f)
			inspectionsPerAttempt := int64(1)
			if mode == "version-status" {
				f.ready.Store(false)
			} else {
				f.inventoryMismatch.Store(true)
				inspectionsPerAttempt = 3
			}
			for attempt := 0; attempt < 2; attempt++ {
				owner, err := f.advance(t, f.setup)
				if !errors.Is(err, kaggle.ErrCPUInputUnresolved) || owner.Phase != ManagedStaging || owner.Input == nil || owner.PreparedSource != nil || owner.Execution != nil || f.saves.Load() != 0 {
					t.Fatal("positive identity without full Ready authorized the automatic binder", err)
				}
				if !reflect.DeepEqual(checkpoint, ciReadCheckpoint(t, f.f.c, owner.ID)) {
					t.Fatal("partial readiness changed original unknown-Create checkpoint")
				}
				ciReopenOriginal(t, f)
			}
			if f.inspections.Load() != 2*inspectionsPerAttempt || f.creates.Load() != 1 || f.starts.Load() != int64(len(f.manifest.Files)) || f.puts.Load() != f.starts.Load() {
				t.Fatal("partial identity recovery repeated effects or skipped fresh readiness")
			}
			f.ready.Store(true)
			f.inventoryMismatch.Store(false)
			owner, err := f.advance(t, f.setup)
			if err != nil || owner.Phase != ManagedStaged || owner.PreparedSource != nil || f.saves.Load() != 0 {
				t.Fatal("later full original readiness did not finish staging separately", err)
			}
		})
	}
}

func TestAutomaticCPUInputUnknownCreateRecoveredReadyKeepsOriginalStartCutoff(t *testing.T) {
	f, stop := cueFixture(t, "marker")
	checkpoint := ciUnknownCreate(t, f)
	ciReopenOriginal(t, f)
	owner, err := f.advance(t, f.setup)
	if err != nil || owner.Phase != ManagedStaged || owner.Input == nil || owner.PreparedSource != nil {
		t.Fatal("fixture failed to recover readiness before original cutoff", err)
	}
	cuePast(t, stop)
	owner, err = f.advance(t, f.setup)
	if err != nil || owner.Phase != ManagedClosed || owner.ClosureReason != cpuUnsubmittedStartExpired || owner.SlotHeld || owner.Execution != nil || owner.PreparedSource != nil || f.saves.Load() != 0 {
		t.Fatal("recovered readiness renewed the original start window or reached submit", err)
	}
	if !reflect.DeepEqual(checkpoint, ciReadCheckpoint(t, f.f.c, owner.ID)) || f.creates.Load() != 1 || f.starts.Load() != int64(len(f.manifest.Files)) || f.puts.Load() != f.starts.Load() {
		t.Fatal("expired original changed unknown input history or repeated its effects")
	}
}
