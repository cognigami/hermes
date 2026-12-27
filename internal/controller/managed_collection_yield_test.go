package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func collectionYieldFixture(t *testing.T) (*fcFixture, ManagedSession, contracts.FiniteBundleEnvelope, *drProvider) {
	t.Helper()
	f := fcNew(t)
	fcSubmit(t, f.c, "collection-yield", nil)
	owner, envelope := fcPlan(t, f)
	owner = drPrepared(t, f, owner, envelope)
	provider := &drProvider{mcFake()}
	provider.execution = *owner.Execution
	return f, owner, envelope, provider
}

func collectionYieldCandidate(t *testing.T, provider *drProvider, member contracts.FiniteMember, files int) (kaggle.OutputEntry, contracts.CandidateReport, []string) {
	t.Helper()
	candidate, _ := singleCandidate(*member.Work.Assignment, member.Work.Units[0])
	candidate.Files = nil
	var blobs []string
	for i := 0; i < files; i++ {
		body := []byte(fmt.Sprintf("opaque collection fixture %s file %d", candidate.AssignmentID, i))
		artifact := contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "text/plain"}
		candidate.Files = append(candidate.Files, contracts.ResultFile{Path: fmt.Sprintf("file-%d.txt", i), Artifact: artifact})
		name := "blobs/" + artifact.Digest
		provider.files[name] = body
		blobs = append(blobs, name)
	}
	report := contracts.CandidateReport{Receipt: finiteReceipt(*member.Work.Assignment, "yield-"+candidate.AssignmentID), Candidate: candidate}
	digest, err := contracts.Digest(candidate)
	if err != nil {
		t.Fatal(err)
	}
	entry := mcFile(t, provider.mcProvider, "candidates/"+digest+".json", encoded(report))
	return entry, report, blobs
}

func collectionYieldStep(t *testing.T, c *Controller, owner ManagedSession, provider *drProvider) (ManagedSession, error) {
	t.Helper()
	msDue(t, c, owner.ID)
	claimed, action, err := c.managedClaimOwner(context.Background(), fixedCPUPlannedKind, owner.ID)
	if err != nil || action != "collect" {
		t.Fatal("collection claim", action, err)
	}
	_, err = c.CollectManagedOutputs(context.Background(), claimed, provider)
	// Exercise durable collector checkpoints independently of aggregate finish
	// proposals. The normal managed-step integration uses the same checkpoints.
	return c.managedFinish(context.Background(), claimed, nil, err)
}

func TestManagedCollectionYieldDoesNotSkipUnopenedTail(t *testing.T) {
	f, owner, envelope, provider := collectionYieldFixture(t)
	var entries []kaggle.OutputEntry
	failed := map[string]bool{}
	for i := 0; i < managedCollectionOpenQuantum; i++ {
		name := "candidates/" + contracts.Hash([]byte(fmt.Sprintf("failed metadata %d", i))) + ".json"
		failed[name] = true
		entries = append(entries, kaggle.OutputEntry{Path: name})
	}
	tail, _, _ := collectionYieldCandidate(t, provider, envelope.Bundle.Members[0], 1)
	entries = append(entries, tail)
	provider.pages = []mcPage{{page: kaggle.OutputPage{Entries: entries, Cursor: "opaque-end-must-stay-pending"}}}
	provider.openHook = func(_ context.Context, name string) (io.ReadCloser, error) {
		if failed[name] {
			return nil, &kaggle.CPUHTTPError{Status: 429}
		}
		body, ok := provider.files[name]
		if !ok {
			return nil, errors.New("unknown synthetic output")
		}
		return io.NopCloser(strings.NewReader(string(body))), nil
	}
	first, err := collectionYieldStep(t, f.c, owner, provider)
	if !managedCPUCommittedPending(err) || first.collectionPage == nil || provider.opens[tail.Path] != 0 {
		t.Fatal("first bounded turn did not retain its unattempted tail", err)
	}
	second, err := collectionYieldStep(t, f.c, first, provider)
	ack, ackErr := f.c.FiniteAcknowledgment(context.Background(), owner.BundleDigest)
	if !managedCPUCommittedPending(err) || ackErr != nil || provider.opens[tail.Path] != 1 || finiteRawCount(ack) != 1 {
		t.Fatal("a no-open yield starved the readable tail behind a full failed quantum", provider.opens[tail.Path], finiteRawCount(ack), first.collectionPage.Next, err, ackErr)
	}
	if second.collectionPage == nil || len(second.collectionPage.Pending) != len(failed) || second.Cursor != owner.Cursor || second.CollectionComplete || provider.lists != 1 {
		t.Fatal("good-tail progress skipped failed siblings or the original page token")
	}
}

func TestManagedCollectionYieldThroughManagedStepKeepsCheckpoint(t *testing.T) {
	f, owner, envelope, provider := collectionYieldFixture(t)
	entry, _, blobs := collectionYieldCandidate(t, provider, envelope.Bundle.Members[0], 12)
	provider.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{entry}, Cursor: "opaque-finished-page", Complete: true}}}
	provider.intent = kaggle.SubmissionIntent{Key: owner.SubmissionKey, Stage: kaggle.StagePlan{Key: owner.StageKey, Bundle: envelope, WorkersPerSession: owner.WorkersPerSession}, Input: *owner.Input}
	advance := func() ManagedSession {
		t.Helper()
		msDue(t, f.c, owner.ID)
		result, err := f.c.advanceManagedOwnerWithProvider(context.Background(), fixedCPUPlannedKind, owner.ID, func(context.Context, ManagedSession, kaggle.StagePlan) (kaggle.Provider, error) {
			return provider, nil
		}, f.c.CollectManagedOutputs)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	yielded := advance()
	if yielded.Phase != ManagedRunning || yielded.collectionPage == nil || yielded.Cursor != owner.Cursor || yielded.CollectionComplete || yielded.ActiveInstance != "" {
		t.Fatal("aggregate finish erased a yielded durable page or skipped status opportunity")
	}
	observed := advance()
	if observed.Phase != ManagedCollecting || !observed.ExecutionTerminal || observed.SlotHeld || observed.collectionPage == nil {
		t.Fatal("intervening exact observation lost retained collection progress")
	}
	finished := advance()
	ack, err := f.c.FiniteAcknowledgment(context.Background(), owner.BundleDigest)
	if err != nil || finished.Phase != ManagedUnresolved || !finished.CollectionComplete || finished.collectionPage != nil || finished.Cursor != "opaque-finished-page" || finiteRawCount(ack) != 1 || provider.lists != 1 {
		t.Fatal("managed finish lost final page progress or invented missing member finals", err)
	}
	for _, blob := range blobs {
		if provider.opens[blob] != 1 {
			t.Fatal("managed-step resume repeated a linked payload", blob)
		}
	}
}

func TestManagedCollectionPageCloneAndValidation(t *testing.T) {
	page := &managedCollectionPage{StartCursor: "start", EndCursor: "opaque-end", Pending: []kaggle.OutputEntry{{Path: "bundle.json", Size: mcSize(7)}}}
	copy := cloneManagedCollectionPage(page)
	*copy.Pending[0].Size = 9
	copy.Pending[0].Path = "changed"
	if *page.Pending[0].Size != 7 || page.Pending[0].Path != "bundle.json" || cloneManagedCollectionPage(nil) != nil {
		t.Fatal("continuation clone aliases original metadata")
	}
	if err := validateManagedCollectionPage(page, "start"); err != nil {
		t.Fatal(err)
	}
	for _, alter := range []func(*managedCollectionPage){
		func(p *managedCollectionPage) { p.StartCursor = "foreign" },
		func(p *managedCollectionPage) { p.EndCursor = strings.Repeat("x", 4097) },
		func(p *managedCollectionPage) { p.Pending = nil },
		func(p *managedCollectionPage) { p.Next = -1 },
		func(p *managedCollectionPage) { p.Next = len(p.Pending) },
		func(p *managedCollectionPage) { p.Pending[0].Path = "../outside" },
		func(p *managedCollectionPage) { p.Pending[0].Path = "https://synthetic.invalid/PRIVATE-CAPABILITY" },
		func(p *managedCollectionPage) { p.Pending[0].Path = "candidates/not-a-digest.json" },
		func(p *managedCollectionPage) { p.Pending[0].Size = mcSize(contracts.MaxMetadataBytes + 1) },
		func(p *managedCollectionPage) { p.Pending[0].Size = mcSize(-1) },
		func(p *managedCollectionPage) { p.Pending = append(p.Pending, p.Pending[0]) },
		func(p *managedCollectionPage) { p.Pending = make([]kaggle.OutputEntry, kaggle.MaxOutputEntries+1) },
	} {
		bad := cloneManagedCollectionPage(page)
		alter(bad)
		if err := validateManagedCollectionPage(bad, "start"); err == nil {
			t.Fatal("invalid continuation accepted", bad)
		}
	}
}

func TestManagedCollectionYieldRotatesSiblingAndResumesLinkedBlobsAfterRestart(t *testing.T) {
	f, owner, envelope, provider := collectionYieldFixture(t)
	a, _, blobsA := collectionYieldCandidate(t, provider, envelope.Bundle.Members[0], 12)
	b, _, blobsB := collectionYieldCandidate(t, provider, envelope.Bundle.Members[1], 1)
	provider.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{a, b}, Cursor: "opaque-next"}}}
	updated, err := collectionYieldStep(t, f.c, owner, provider)
	if err != nil || updated.Cursor != owner.Cursor || updated.collectionPage == nil || updated.collectionPage.Next != 1 || provider.lists != 1 {
		t.Fatal("slice lost its exact page/next sibling", updated, err)
	}
	var opens int
	for _, count := range provider.opens {
		opens += count
	}
	ack, err := f.c.FiniteAcknowledgment(context.Background(), owner.BundleDigest)
	if err != nil || finiteRawCount(ack) != 0 || opens != managedCollectionOpenQuantum {
		t.Fatal("slice fabricated ACK or exceeded open quantum", ack, provider.opens, err)
	}
	if err := f.c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reopened.Close() })
	updated, err = collectionYieldStep(t, reopened, updated, provider)
	if err != nil || updated.Cursor != "opaque-next" || updated.collectionPage != nil || updated.CollectionComplete || provider.lists != 1 || updated.Execution == nil || *updated.Execution != *owner.Execution || *updated.PreparedSource != *owner.PreparedSource {
		t.Fatal("restart lost page, pins, cursor or honest completeness", updated, err)
	}
	ack, err = reopened.FiniteAcknowledgment(context.Background(), owner.BundleDigest)
	if err != nil || finiteRawCount(ack) != 2 || provider.opens[a.Path] != 2 || provider.opens[b.Path] != 1 {
		t.Fatal("unfinished metadata/sibling resume changed ACKs", ack, provider.opens, err)
	}
	for _, name := range append(blobsA, blobsB...) {
		if provider.opens[name] != 1 {
			t.Fatal("linked blob reopened after yield/restart", name, provider.opens[name])
		}
	}
	if ingressCount(t, reopened, "acceptances") != 0 || ingressCount(t, reopened, "ingress_transfers") != 0 {
		t.Fatal("collection fabricated acceptance or leaked active ingress")
	}
	provider.pages = []mcPage{{err: kaggle.ErrCursorExpired}, {page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{b, a}, Cursor: "relisted-end"}}}
	updated, err = collectionYieldStep(t, reopened, updated, provider)
	if !errors.Is(err, kaggle.ErrCursorExpired) || updated.Cursor != "" || updated.collectionPage != nil {
		t.Fatal("expired opaque token did not reset only listing position", updated, err)
	}
	updated, err = collectionYieldStep(t, reopened, updated, provider)
	if err != nil || updated.Cursor != "relisted-end" || provider.opens[a.Path] != 2 || provider.opens[b.Path] != 1 || provider.lists != 3 {
		t.Fatal("reordered listing reread acknowledged metadata", updated, provider.opens, err)
	}
}

func TestManagedCollectionYieldPreservesFailedSiblingAndMixedCauses(t *testing.T) {
	f, owner, envelope, provider := collectionYieldFixture(t)
	bad := "candidates/" + contracts.Hash([]byte("unreadable synthetic candidate")) + ".json"
	a, _, _ := collectionYieldCandidate(t, provider, envelope.Bundle.Members[0], 12)
	local := errors.New("independent synthetic local failure")
	remote := &kaggle.CPUHTTPError{Status: 429}
	provider.openHook = func(_ context.Context, name string) (io.ReadCloser, error) {
		if name == bad {
			return nil, errors.Join(remote, local, io.ErrUnexpectedEOF)
		}
		return io.NopCloser(strings.NewReader(string(provider.files[name]))), nil
	}
	provider.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{{Path: bad}, a}, Cursor: "must-wait"}}}
	updated, err := collectionYieldStep(t, f.c, owner, provider)
	if !errors.Is(err, remote) || !errors.Is(err, local) || !errors.Is(err, io.ErrUnexpectedEOF) || cleanCollection429(err) || managedCPUCommittedPending(err) || updated.Cursor != owner.Cursor || updated.collectionPage == nil {
		t.Fatal("yield erased/reclassified mixed failure or skipped sibling", updated, err)
	}
	updated, err = collectionYieldStep(t, f.c, updated, provider)
	ack, ackErr := f.c.FiniteAcknowledgment(context.Background(), owner.BundleDigest)
	if !errors.Is(err, local) || ackErr != nil || finiteRawCount(ack) != 1 || updated.Cursor != owner.Cursor || updated.collectionPage == nil || len(updated.collectionPage.Pending) != 1 || updated.collectionPage.Pending[0].Path != bad || provider.lists != 1 {
		t.Fatal("failed first sibling starved good work or lost its retry", updated, ack, err, ackErr)
	}
}

func TestManagedCollectionYieldWithinFinalDependencies(t *testing.T) {
	f, owner, envelope, provider := collectionYieldFixture(t)
	member := envelope.Bundle.Members[0]
	candidateEntry, report, blobs := collectionYieldCandidate(t, provider, member, 12)
	digest, err := contracts.Digest(report.Candidate)
	if err != nil {
		t.Fatal(err)
	}
	inventory := finiteNoStart(envelope, member)
	inventory.Reconciliation.ProcessStarted = true
	inventory.Reconciliation.Started = []string{report.Candidate.UnitID}
	inventory.Reconciliation.CandidateDigests = []string{digest}
	inventory.Final.NeverStarted = nil
	inventory.Final.Completed = []string{report.Candidate.UnitID}
	final := mcFile(t, provider.mcProvider, "finals/"+member.AssignmentDigest+".json", encoded(inventory))
	provider.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{final}, Cursor: "final-end"}}}
	updated, err := collectionYieldStep(t, f.c, owner, provider)
	ack, ackErr := f.c.FiniteAcknowledgment(context.Background(), owner.BundleDigest)
	if err != nil || ackErr != nil || finiteRawCount(ack) != 0 || updated.collectionPage == nil || updated.Cursor != owner.Cursor {
		t.Fatal("partial final dependency was ACKed", updated, ack, err, ackErr)
	}
	updated, err = collectionYieldStep(t, f.c, updated, provider)
	ack, ackErr = f.c.FiniteAcknowledgment(context.Background(), owner.BundleDigest)
	if err != nil || ackErr != nil || finiteRawCount(ack) != 1 || updated.collectionPage != nil || updated.Cursor != "final-end" || provider.opens[final.Path] != 2 || provider.opens[candidateEntry.Path] != 2 {
		t.Fatal("final dependency failed to progress through quantum", updated, ack, provider.opens, err, ackErr)
	}
	for _, retained := range ack.Members {
		if retained.AssignmentDigest == member.AssignmentDigest && retained.FinalDigest == "" {
			t.Fatal("positive final missing after dependencies imported")
		}
	}
	for _, name := range blobs {
		if provider.opens[name] != 1 {
			t.Fatal("final dependency reread linked blob", name)
		}
	}
}

func TestManagedCollectionPositiveFinalSuppressionDoesNotSuppressUncertainty(t *testing.T) {
	for _, uncertain := range []bool{false, true} {
		t.Run(fmt.Sprint(uncertain), func(t *testing.T) {
			f, owner, envelope, provider := collectionYieldFixture(t)
			member := envelope.Bundle.Members[0]
			inventory := finiteNoStart(envelope, member)
			if uncertain {
				inventory.Uncertain = true
				inventory.Final = nil
				inventory.Reconciliation.Quiescent = false
			}
			if _, err := f.c.ImportFiniteFinal(context.Background(), inventory); err != nil {
				t.Fatal(err)
			}
			name := "finals/" + member.AssignmentDigest + ".json"
			entry := mcFile(t, provider.mcProvider, name, []byte("{"))
			provider.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{entry}, Cursor: "end"}}}
			updated, err := collectionYieldStep(t, f.c, owner, provider)
			if uncertain {
				if err == nil || provider.opens[name] != 1 || updated.Cursor != owner.Cursor {
					t.Fatal("uncertainty hid possible later final metadata", updated, provider.opens, err)
				}
			} else if err != nil || provider.opens[name] != 0 || updated.Cursor != "end" {
				t.Fatal("positive local final ACK did not suppress metadata", updated, provider.opens, err)
			}
		})
	}
}

func TestManagedCollectionYieldKeepsActualRetryAfterThroughActiveClaimRestart(t *testing.T) {
	f, owner, envelope, provider := collectionYieldFixture(t)
	entry, _, _ := collectionYieldCandidate(t, provider, envelope.Bundle.Members[0], 12)
	remote := &kaggle.CPUHTTPError{Status: 429, RetryAfter: time.Minute}
	provider.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{entry}, Cursor: "later", Complete: true, RetryAfter: time.Minute}, err: remote}}
	msDue(t, f.c, owner.ID)
	claimed, action, err := f.c.managedClaimOwner(context.Background(), fixedCPUPlannedKind, owner.ID)
	if err != nil || action != "collect" {
		t.Fatal(action, err)
	}
	before := time.Now()
	_, err = f.c.CollectManagedOutputs(context.Background(), claimed, provider)
	if !errors.Is(err, remote) {
		t.Fatal("real listing cause lost on yield", err)
	}
	retained, err := f.c.ManagedSession(context.Background(), owner.ID)
	if err != nil || retained.collectionPage == nil || retained.collectionPage.Complete || retained.NextDue.Before(before.Add(time.Minute)) {
		t.Fatal("checkpoint lost hint or promoted errored listing", retained, err)
	}
	if err := f.c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := reopened.recoverManagedClaimOnly(context.Background(), fixedCPUPlannedKind, owner.ID); err != nil {
		t.Fatal(err)
	}
	recovered, err := reopened.ManagedSession(context.Background(), owner.ID)
	if err != nil || recovered.ActiveInstance != "" || !recovered.NextDue.Equal(retained.NextDue) || recovered.collectionPage == nil {
		t.Fatal("restart erased actual hint or private continuation", recovered, err)
	}
	if _, _, err := reopened.managedClaimOwner(context.Background(), fixedCPUPlannedKind, owner.ID); err != ErrManagedUnavailable || provider.lists != 1 {
		t.Fatal("future Retry-After allowed early collection", err)
	}
}

func TestManagedCollectionYieldClassificationIsExact(t *testing.T) {
	local := errors.New("independent failure")
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{errManagedCollectionYield, true},
		{&collectionFailure{operation: "blob", cause: errManagedCollectionYield}, true},
		{errors.Join(errManagedCollectionYield, local), false},
		{&collectionFailure{cause: errors.Join(errManagedCollectionYield, context.Canceled)}, false},
		{fmt.Errorf("foreign wrapper: %w", errManagedCollectionYield), false},
		{context.Canceled, false},
		{io.EOF, false},
	} {
		if managedCollectionYield(tc.err) != tc.want || cleanCollection429(tc.err) || managedCPUExpectedCause(tc.err) && tc.err == errManagedCollectionYield {
			t.Fatal("yield classification changed failure provenance", tc.err)
		}
	}
}
