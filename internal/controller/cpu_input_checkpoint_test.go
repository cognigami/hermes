package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func cpuCheckpointFixture(t *testing.T) (*fcFixture, ManagedSession, func()) {
	t.Helper()
	f := fcNew(t)
	fcSubmit(t, f.c, "input-checkpoint", nil)
	fcPlan(t, f)
	_, finish, err := f.c.beginArtifactTransfer(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	release := func() { once.Do(finish) }
	t.Cleanup(release) // Release the outer lifetime before fixture Close.
	claimed, action, err := f.c.managedClaimKind(context.Background(), fixedCPUPlannedKind)
	if err != nil || action != "stage" {
		t.Fatal("claim original stage operation", claimed, action, err)
	}
	return f, claimed, release
}
func cpuCheckpointDataset() kaggle.CPUInputDatasetSpec {
	return kaggle.CPUInputDatasetSpec{Owner: "fixture-owner", Slug: "unique-input", Title: "Immutable synthetic input", LicenseName: "other"}
}
func cpuCheckpointPrepare(t *testing.T, f *fcFixture, claimed ManagedSession) kaggle.CPUInputCheckpoint {
	t.Helper()
	state, err := f.c.prepareManagedCPUInput(context.Background(), claimed, f.runtime.Executable, cpuCheckpointDataset())
	if err != nil {
		t.Fatal(err)
	}
	return state
}

func TestManagedCPUInputPreparationCatalogBindingAndPrivateIsolation(t *testing.T) {
	f, claimed, _ := cpuCheckpointFixture(t)
	ctx := context.Background()
	original, err := f.c.FiniteBundle(ctx, claimed.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	beforeOwner, err := f.c.ManagedSession(ctx, claimed.ID)
	if err != nil {
		t.Fatal(err)
	}
	catalogCount := ingressCount(t, f.c, "artifacts")
	state := cpuCheckpointPrepare(t, f, claimed)
	if ingressCount(t, f.c, "artifacts") != catalogCount+1 {
		t.Fatal("preparation did not publish one ordinary manifest artifact")
	}
	again := cpuCheckpointPrepare(t, f, claimed)
	if !reflect.DeepEqual(state, again) || ingressCount(t, f.c, "artifacts") != catalogCount+1 {
		t.Fatal("idempotent preparation drifted or republished a new artifact")
	}
	manifest, err := f.c.managedCPUInputManifest(ctx, claimed, state)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := f.c.managedPlan(ctx, claimed)
	if err != nil || manifest.Validate(plan, f.runtime.Executable) != nil {
		t.Fatal("published manifest not bound to original plan", err)
	}
	state.Uploads[0].Started = true
	state, err = f.c.saveManagedCPUInput(ctx, claimed, state)
	if err != nil {
		t.Fatal(err)
	}
	state.Uploads[0].Token, state.Uploads[0].CreateURL = "SYNTHETIC-CAPABILITY-TOKEN", "https://synthetic.invalid/upload?cap=SYNTHETIC-CAPABILITY-URL"
	state, err = f.c.saveManagedCPUInput(ctx, claimed, state)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.c.saveManagedCPUInput(ctx, claimed, state.Clone()); err != nil {
		t.Fatal("idempotent write rejected", err)
	}
	state.Uploads[0].Token = "caller mutation"
	loaded, err := f.c.loadManagedCPUInput(ctx, claimed)
	if err != nil || loaded.Uploads[0].Token != "SYNTHETIC-CAPABILITY-TOKEN" {
		t.Fatal("caller mutation changed retained checkpoint", err)
	}
	loaded.Uploads[0].CreateURL = "caller mutation"
	loaded, err = f.c.loadManagedCPUInput(ctx, claimed)
	if err != nil || !strings.Contains(loaded.Uploads[0].CreateURL, "synthetic.invalid") {
		t.Fatal("load aliases private state", err)
	}
	var private, public []byte
	if err = f.c.db.QueryRow("SELECT input_stage,manifest FROM managed_sessions WHERE id=?", claimed.ID).Scan(&private, &public); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(private, []byte("SYNTHETIC-CAPABILITY")) || bytes.Contains(public, []byte("SYNTHETIC-CAPABILITY")) {
		t.Fatal("capability did not stay in private column")
	}
	current, err := f.c.ManagedSession(ctx, claimed.ID)
	if err != nil || !bytes.Equal(encoded(beforeOwner), encoded(current)) {
		t.Fatal("checkpoint changed public owner, phase or revision", err)
	}
	status, err := f.c.Status(ctx, original.Bundle.Members[0].Work.Assignment.RunID)
	if err != nil || bytes.Contains(encoded(status), []byte("SYNTHETIC-CAPABILITY")) || bytes.Contains(encoded(current), []byte("SYNTHETIC-CAPABILITY")) {
		t.Fatal("public state leaked capability", err)
	}
	after, err := f.c.FiniteBundle(ctx, claimed.BundleID)
	if err != nil || !bytes.Equal(encoded(original), encoded(after)) {
		t.Fatal("checkpoint mutated sealed membership or rights", err)
	}
	// Existing ordinary owner saves must leave the private column untouched.
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err = managedSave(tx, current); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	reloaded, err := f.c.loadManagedCPUInput(ctx, claimed)
	if err != nil || reloaded.Uploads[0].Token != "SYNTHETIC-CAPABILITY-TOKEN" {
		t.Fatal("managedSave erased private progress", err)
	}
}

func TestManagedCPUInputPreparationRejectsDriftAndUnverifiedAgent(t *testing.T) {
	f, claimed, _ := cpuCheckpointFixture(t)
	ctx := context.Background()
	before := ingressCount(t, f.c, "artifacts")
	unknown := f.runtime.Executable
	unknown.Digest = contracts.Hash([]byte("not cataloged"))
	if _, err := f.c.prepareManagedCPUInput(ctx, claimed, unknown, cpuCheckpointDataset()); err == nil {
		t.Fatal("unverified agent was accepted")
	}
	if ingressCount(t, f.c, "artifacts") != before {
		t.Fatal("unverified preparation published a manifest")
	}
	original := cpuCheckpointPrepare(t, f, claimed)
	changed := cpuCheckpointDataset()
	changed.Slug = "different-input"
	if _, err := f.c.prepareManagedCPUInput(ctx, claimed, f.runtime.Executable, changed); err == nil {
		t.Fatal("dataset binding replaced")
	}
	otherBytes := []byte("another verified agent fixture")
	other := contracts.Artifact{Digest: contracts.Hash(otherBytes), Size: int64(len(otherBytes)), MediaType: "application/octet-stream"}
	if err := f.c.PublishArtifact(ctx, other.Digest, other.Size, "", bytes.NewReader(otherBytes)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.c.prepareManagedCPUInput(ctx, claimed, other, cpuCheckpointDataset()); err == nil {
		t.Fatal("agent binding replaced")
	}
	next := original.Clone()
	next.Manifest.Digest = other.Digest
	if _, err := f.c.saveManagedCPUInput(ctx, claimed, next); err == nil {
		t.Fatal("manifest binding replaced")
	}
	current, err := f.c.loadManagedCPUInput(ctx, claimed)
	if err != nil || !reflect.DeepEqual(current, original) {
		t.Fatal("rejected drift changed original checkpoint", err)
	}
}

func TestManagedCPUInputPreparationRequiresOriginalBlobCatalogMembership(t *testing.T) {
	f, claimed, _ := cpuCheckpointFixture(t)
	ctx := context.Background()
	body := []byte("separately verified infrastructure agent fixture")
	agent := contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/octet-stream"}
	if err := f.c.PublishArtifact(ctx, agent.Digest, agent.Size, "", bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	// An intact filesystem blob cannot substitute for its verified catalog row.
	if _, err := f.c.db.Exec("DELETE FROM artifacts WHERE digest=?", f.runtime.Executable.Digest); err != nil {
		t.Fatal(err)
	}
	count := ingressCount(t, f.c, "artifacts")
	if _, err := f.c.prepareManagedCPUInput(ctx, claimed, agent, cpuCheckpointDataset()); err == nil {
		t.Fatal("missing original blob catalog entry was accepted")
	}
	if ingressCount(t, f.c, "artifacts") != count {
		t.Fatal("invalid preparation published a manifest")
	}
}

func TestManagedCPUInputCheckpointFencesClaimAndFailedCommit(t *testing.T) {
	f, claimed, _ := cpuCheckpointFixture(t)
	state := cpuCheckpointPrepare(t, f, claimed)
	for _, test := range []struct {
		name   string
		change func(*ManagedSession)
	}{
		{"revision", func(o *ManagedSession) { o.OperationRevision++ }},
		{"instance", func(o *ManagedSession) { o.ActiveInstance = "foreign-instance" }},
		{"phase", func(o *ManagedSession) { o.Phase = ManagedRunning }},
		{"provider", func(o *ManagedSession) { o.ProviderKind = kaggle.FakeNativeDarwin }},
		{"owner", func(o *ManagedSession) { o.ID = "foreign-owner" }},
		{"bundle", func(o *ManagedSession) { o.BundleDigest = contracts.Hash([]byte("foreign")) }},
		{"stage-key", func(o *ManagedSession) { o.StageKey = "foreign-key" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			foreign := claimed
			test.change(&foreign)
			if _, err := f.c.loadManagedCPUInput(context.Background(), foreign); err == nil {
				t.Fatal("foreign load accepted")
			}
			if _, err := f.c.saveManagedCPUInput(context.Background(), foreign, state); err == nil {
				t.Fatal("foreign save accepted")
			}
		})
	}
	next := state.Clone()
	next.Uploads[0].Started = true
	failure := errors.New("injected private checkpoint commit failure")
	before, after := 0, 0
	f.c.testCommitBoundary = func(operation string, committed bool) error {
		if operation != "cpu-input-checkpoint" {
			return nil
		}
		if committed {
			after++
			return nil
		}
		before++
		return failure
	}
	_, err := f.c.saveManagedCPUInput(context.Background(), claimed, next)
	f.c.testCommitBoundary = nil
	if err != failure || before != 1 || after != 0 {
		t.Fatal("commit failure suppressed or transaction committed", err, before, after)
	}
	current, err := f.c.loadManagedCPUInput(context.Background(), claimed)
	if err != nil || !reflect.DeepEqual(current, state) {
		t.Fatal("failed commit changed private progress", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	f.c.testCommitBoundary = func(operation string, committed bool) error {
		if operation == "cpu-input-checkpoint" && !committed {
			cancel()
		}
		return nil
	}
	_, err = f.c.saveManagedCPUInput(ctx, claimed, next)
	f.c.testCommitBoundary = nil
	if err != nil || ctx.Err() != context.Canceled {
		t.Fatal("owned metadata cancellation lost checkpoint", err)
	}
}

func TestManagedCPUInputCheckpointReopenRetainsUnknownIntentAndHandles(t *testing.T) {
	f, claimed, release := cpuCheckpointFixture(t)
	ctx := context.Background()
	state := cpuCheckpointPrepare(t, f, claimed)
	state.Uploads[0].Started = true
	state, err := f.c.saveManagedCPUInput(ctx, claimed, state)
	if err != nil {
		t.Fatal(err)
	}
	// No response handle exists yet: this remains an unknown side effect.
	if state.Uploads[0].Token != "" || state.Uploads[0].Complete {
		t.Fatal("intent invented upload result")
	}
	state.Uploads[0].Token, state.Uploads[0].CreateURL = "SYNTHETIC-CAPABILITY-TOKEN", "https://synthetic.invalid/upload?cap=SYNTHETIC-CAPABILITY-URL"
	state, err = f.c.saveManagedCPUInput(ctx, claimed, state)
	if err != nil {
		t.Fatal(err)
	}
	state.Uploads[0].Complete = true
	state, err = f.c.saveManagedCPUInput(ctx, claimed, state)
	if err != nil {
		t.Fatal(err)
	}
	state.Uploads[1].Started = true
	state, err = f.c.saveManagedCPUInput(ctx, claimed, state)
	if err != nil {
		t.Fatal(err)
	}
	release()
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	_, finish, err := reopened.beginArtifactTransfer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	if _, err = reopened.loadManagedCPUInput(ctx, claimed); err == nil {
		t.Fatal("old controller instance retained checkpoint authority")
	}
	current, action, err := reopened.managedClaimKind(ctx, fixedCPUPlannedKind)
	if err != nil || action != "stage" {
		t.Fatal("recover original staging owner", current, action, err)
	}
	loaded, err := reopened.loadManagedCPUInput(ctx, current)
	if err != nil || !reflect.DeepEqual(loaded, state) {
		t.Fatal("known handle, completion prefix or unknown intent lost", err)
	}
	if current.ID != claimed.ID || current.BundleDigest != claimed.BundleDigest || !current.SlotHeld || current.Input != nil || current.PreparedSource != nil {
		t.Fatal("reopen created execution/readiness/source or changed ownership")
	}
	cleared := loaded.Clone()
	cleared.Uploads[1].Started = false
	if _, err = reopened.saveManagedCPUInput(ctx, current, cleared); err == nil {
		t.Fatal("reopen allowed a second start by clearing original intent")
	}
	if _, err = reopened.prepareManagedCPUInput(ctx, current, f.runtime.Executable, cpuCheckpointDataset()); err != nil {
		t.Fatal("reopen could not reuse original preparation", err)
	}
}

func TestManagedCPUInputColumnMigrationPreservesExistingOwner(t *testing.T) {
	f, claimed, release := cpuCheckpointFixture(t)
	ctx := context.Background()
	before, err := f.c.ManagedSession(ctx, claimed.ID)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := f.c.FiniteBundle(ctx, claimed.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.c.db.Exec("ALTER TABLE managed_sessions DROP COLUMN input_stage"); err != nil {
		t.Fatal(err)
	}
	release()
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	after, err := c.ManagedSession(ctx, claimed.ID)
	if err != nil || !bytes.Equal(encoded(before), encoded(after)) {
		t.Fatal("migration changed existing owner rights", err)
	}
	afterBundle, err := c.FiniteBundle(ctx, claimed.BundleID)
	if err != nil || !bytes.Equal(encoded(bundle), encoded(afterBundle)) {
		t.Fatal("migration changed original seal", err)
	}
	var stage []byte
	if err = c.db.QueryRow("SELECT input_stage FROM managed_sessions WHERE id=?", claimed.ID).Scan(&stage); err != nil || stage != nil {
		t.Fatal("migration invented private upload intent", err, fmt.Sprint(stage))
	}
}
