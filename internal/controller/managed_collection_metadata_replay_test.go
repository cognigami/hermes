package controller

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// Only the protocol kind differs from the existing scripted map/page provider.
// List/Open operate on memory; Stage/Submit/Observe are never invoked here.
type metadataReplayCPUProvider struct{ *mcProvider }

func (*metadataReplayCPUProvider) Kind() string { return kaggle.CPUHTTPProtocol }

func TestManagedCollectionAlreadyRawMetadataReplay(t *testing.T) {
	previous := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	f := fcNew(t)
	fcSubmit(t, f.c, "metadata-replay", nil)
	owner, envelope := fcPlan(t, f)
	if len(envelope.Bundle.Members) != 2 {
		t.Fatal("fixture requires two original members")
	}
	ctx := context.Background()
	provider := &metadataReplayCPUProvider{mcFake()}
	// Model an already-qualified collecting owner. These are inert original
	// metadata bindings, not a provider observation or runtime execution.
	source := []byte("opaque pinned source fixture; never interpreted")
	sourceRef := contracts.Artifact{Digest: contracts.Hash(source), Size: int64(len(source)), MediaType: "text/x-python"}
	if err := f.c.PublishArtifact(ctx, sourceRef.Digest, sourceRef.Size, "", bytes.NewReader(source)); err != nil {
		t.Fatal(err)
	}
	owner.Phase = ManagedCollecting
	owner.Execution = &provider.execution
	owner.Input = &kaggle.Ref{Owner: "local-fixture", Slug: "original-input", Version: 1, Private: true}
	owner.PreparedSource = &sourceRef
	owner.ExecutionTerminal, owner.SlotHeld = true, false
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := managedSave(tx, owner); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	originalBundle := encoded(envelope)
	var reports [2]contracts.CandidateReport
	var entries [2]kaggle.OutputEntry
	var digests, blobs [2]string
	for i, member := range envelope.Bundle.Members {
		a := *member.Work.Assignment
		unit := a.Units[0]
		// Opaque synthetic text, not scientific/numerical output.
		body := []byte("opaque synthetic alpha")
		if i == 1 {
			body = []byte("opaque synthetic bravo")
		}
		ref := contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "text/plain"}
		candidate := contracts.Candidate{SchemaVersion: 1, UnitID: unit.UnitID, SpecDigest: unit.SpecDigest, AssignmentID: a.AssignmentID, AttemptID: a.AssignmentID, Outcome: "complete", Files: []contracts.ResultFile{{Path: "opaque.txt", Artifact: ref}}}
		reports[i] = contracts.CandidateReport{Receipt: finiteReceipt(a, "metadata-replay-"+a.AssignmentID), Candidate: candidate}
		digests[i], err = contracts.Digest(candidate)
		if err != nil {
			t.Fatal(err)
		}
		entries[i] = mcFile(t, provider.mcProvider, "candidates/"+digests[i]+".json", encoded(reports[i]))
		blobs[i] = "blobs/" + ref.Digest
		provider.files[blobs[i]] = body
	}
	step := func(page kaggle.OutputPage, seedBlocks bool) {
		t.Helper()
		msDue(t, f.c, owner.ID)
		provider.pages = append(provider.pages, mcPage{page: page})
		updated, err := f.c.advanceManagedOwnerWithProvider(ctx, fixedCPUPlannedKind, owner.ID, func(_ context.Context, claimed ManagedSession, plan kaggle.StagePlan) (kaggle.Provider, error) {
			if claimed.BundleDigest != envelope.BundleDigest || plan.Bundle.BundleDigest != envelope.BundleDigest || claimed.Execution == nil || *claimed.Execution != provider.execution || claimed.PreparedSource == nil || *claimed.PreparedSource != sourceRef || claimed.ActiveInstance != f.c.instance {
				t.Fatal("collection lost its original bundle/execution/source/claim binding")
			}
			return provider, nil
		}, func(step context.Context, claimed ManagedSession, p kaggle.Provider) (ManagedCollectionProgress, error) {
			if seedBlocks {
				// A retained RAW can coexist with a stale scoped access fact.
				// Existing successful imports clear these facts locally; a future
				// metadata optimization must not silently lose that behavior.
				var failures []error
				for _, report := range reports {
					failures = append(failures, &collectionFailure{assignment: report.AssignmentID, unit: report.Candidate.UnitID, operation: "candidate_metadata", cause: &kaggle.CPUHTTPError{Status: 429}})
				}
				if err := f.c.recordCollection429(step, claimed, errors.Join(failures...)); err != nil {
					t.Fatal(err)
				}
				if count := ingressCount(t, f.c, "managed_collection_blocks"); count != 2 {
					t.Fatal("fixture did not record both exact local scoped facts", count)
				}
			}
			return f.c.CollectManagedOutputs(step, claimed, p)
		})
		if err != nil || updated.Cursor != page.Cursor || updated.CollectionComplete || updated.Phase != ManagedCollecting || updated.Execution == nil || *updated.Execution != provider.execution || updated.PreparedSource == nil || *updated.PreparedSource != sourceRef || updated.SlotHeld || !updated.ExecutionTerminal {
			t.Fatal("collection changed authority, cursor or terminal/final facts", updated, err)
		}
	}
	step(kaggle.OutputPage{Entries: []kaggle.OutputEntry{entries[0]}, Cursor: "synthetic-next-page"}, false)
	ack, err := f.c.FiniteAcknowledgment(ctx, envelope.BundleDigest)
	if err != nil || finiteRawCount(ack) != 1 || provider.opens[entries[0].Path] != 1 || provider.opens[blobs[0]] != 1 || provider.opens[entries[1].Path] != 0 {
		t.Fatal("first page did not durably retain only A", ack, provider.opens, err)
	}
	// Import a genuine positive final through the ordinary API, not an ACK
	// fabrication. A later cached candidate-request replay must not erase it.
	member := envelope.Bundle.Members[0]
	inventory := finiteNoStart(envelope, member)
	inventory.Reconciliation.ProcessStarted = true
	inventory.Reconciliation.Started = []string{reports[0].Candidate.UnitID}
	inventory.Reconciliation.CandidateDigests = []string{digests[0]}
	inventory.Final.NeverStarted = nil
	inventory.Final.Completed = []string{reports[0].Candidate.UnitID}
	ack, err = f.c.ImportFiniteFinal(ctx, inventory)
	if err != nil {
		t.Fatal(err)
	}
	finalDigest, err := contracts.Digest(*inventory.Final)
	if err != nil {
		t.Fatal(err)
	}
	step(kaggle.OutputPage{Entries: []kaggle.OutputEntry{entries[0], entries[1]}}, true)
	ack, err = f.c.FiniteAcknowledgment(ctx, envelope.BundleDigest)
	if err != nil || finiteRawCount(ack) != 2 || provider.lists != 2 || provider.opens[entries[0].Path] != 2 || provider.opens[blobs[0]] != 1 || provider.opens[entries[1].Path] != 1 || provider.opens[blobs[1]] != 1 {
		t.Fatal("candidate replay did not reread only metadata while discovering B", ack, provider.opens, provider.lists, err)
	}
	for i, member := range envelope.Bundle.Members {
		found := false
		for _, retained := range ack.Members {
			if retained.AssignmentDigest != member.AssignmentDigest {
				continue
			}
			found = true
			if len(retained.RawPublished) != 1 || retained.RawPublished[0] != digests[i] || (i == 0 && retained.FinalDigest != finalDigest) || (i == 1 && retained.FinalDigest != "") {
				t.Fatal("raw replay changed the genuine member ACK partition", retained)
			}
		}
		if !found {
			t.Fatal("original member missing from current ACK")
		}
	}
	if ingressCount(t, f.c, "managed_collection_blocks") != 0 || ingressCount(t, f.c, "owners") != 1 || ingressCount(t, f.c, "acceptances") != 0 {
		t.Fatal("replay lost scoped clearing or fabricated final/acceptance")
	}
	currentBundle, err := f.c.FiniteBundle(ctx, owner.BundleID)
	if err != nil || !bytes.Equal(originalBundle, encoded(currentBundle)) {
		t.Fatal("collection rewrote the original sealed bundle", err)
	}
	// This characterizes repeat work, not a measured live rate/latency or a
	// production optimization. Empty page cursor does not establish completeness.
}
