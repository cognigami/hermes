package controller

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

type drResponseBody struct {
	reader                    io.Reader
	readFailure, closeFailure error
}

func (b *drResponseBody) Read(p []byte) (int, error) {
	if b.readFailure != nil {
		return 0, b.readFailure
	}
	return b.reader.Read(p)
}
func (b *drResponseBody) Close() error { return b.closeFailure }

type drRoundTrip func(*http.Request) (*http.Response, error)

func (f drRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestDemandRecoveryAccessibleUncertainFinalClearsOnlyThatMembersFinalBlock(t *testing.T) {
	f := drKnownCPU(t)
	c := f.f.c
	first, other := f.env.Bundle.Members[0], f.env.Bundle.Members[1]
	finalName := "compact/finals/" + first.AssignmentDigest + ".json"
	inventory := finiteNoStart(f.env, first)
	inventory.Final = nil
	inventory.Uncertain = true
	inventory.Reconciliation.Quiescent = false
	inventory.Reconciliation.ProcessStarted = true
	candidate, data := singleCandidate(*other.Work.Assignment, other.Work.Units[0])
	digest, _ := contracts.Digest(candidate)
	candidateName := "compact/candidates/" + digest + ".json"
	blobName := "compact/blobs/" + candidate.Files[0].Artifact.Digest
	f.mu.Lock()
	f.files[finalName] = encoded(inventory)
	f.files[candidateName] = encoded(contracts.CandidateReport{Receipt: finiteReceipt(*other.Work.Assignment, "sibling-raw"), Candidate: candidate})
	f.files[blobName] = data
	f.names = []string{finalName, candidateName}
	f.mu.Unlock()
	var mu sync.Mutex
	blobAttempts := 0
	fail := map[string]bool{finalName: true, blobName: true}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		name := r.URL.Query().Get("name")
		blocked := fail[name]
		if r.URL.Path == "/download" && name == blobName {
			blobAttempts++
		}
		mu.Unlock()
		if r.URL.Path == "/download" && blocked {
			http.Error(w, "controlled output unavailable", 429)
			return
		}
		f.serve(w, r)
	}))
	t.Cleanup(server.Close)
	f.server = server
	if _, err := cmAdvance(t, c, f, f.setup, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := cmAdvance(t, c, f, f.setup, c.CollectManagedOutputs); !cleanCollection429(err) {
		t.Fatal("actual scoped failures not retained", err)
	}
	var initial int
	if err := c.db.QueryRow("SELECT count(*) FROM managed_collection_blocks WHERE owner_id=?", f.owner.ID).Scan(&initial); err != nil || initial != 2 {
		t.Fatal("missing paired original final/blob facts", initial, err)
	}
	// Only A's final is now accessible. The retained page must still retry B's
	// original failed dependency even if a fresh listing no longer names it.
	// Its scoped 429 remains in the aggregate; A's accessible uncertainty must
	// nevertheless clear only A's old retrieval fact, not establish finality.
	mu.Lock()
	delete(fail, finalName)
	mu.Unlock()
	f.mu.Lock()
	f.names = []string{finalName}
	f.mu.Unlock()
	if _, err := cmAdvance(t, c, f, f.setup, nil); err != nil {
		t.Fatal(err)
	}
	resumed, failure := cmAdvance(t, c, f, f.setup, c.CollectManagedOutputs)
	var scopes []*collectionFailure
	collectionFailureScopes(failure, &scopes)
	if !cleanCollection429(failure) || !managedCPUCommittedPending(failure) || len(scopes) != 1 || scopes[0].assignment != other.Work.Assignment.AssignmentID || scopes[0].unit != other.Work.Units[0].UnitID || scopes[0].operation != "blob" {
		t.Fatal("accessible A final concealed independent retained B failure", failure)
	}
	mu.Lock()
	attempts := blobAttempts
	mu.Unlock()
	if attempts != 2 || resumed.collectionPage == nil || len(resumed.collectionPage.Pending) != 1 || resumed.collectionPage.Pending[0].Path != strings.TrimPrefix(candidateName, "compact/") {
		t.Fatal("resumed page skipped or forgot B's original failed dependency", attempts)
	}
	var aFacts, bFacts int
	if err := c.db.QueryRow("SELECT count(*) FROM managed_collection_blocks WHERE owner_id=? AND assignment_id=?", f.owner.ID, first.Work.Assignment.AssignmentID).Scan(&aFacts); err != nil {
		t.Fatal(err)
	}
	if err := c.db.QueryRow("SELECT count(*) FROM managed_collection_blocks WHERE owner_id=? AND assignment_id=? AND operation='blob'", f.owner.ID, other.Work.Assignment.AssignmentID).Scan(&bFacts); err != nil {
		t.Fatal(err)
	}
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	blocked, err := unitOwnersInaccessible(tx, first.Work.Assignment.RunID, first.Work.Units[0].UnitID, false)
	tx.Rollback()
	if err != nil || blocked || aFacts != 0 || bFacts != 1 {
		t.Fatal("obsolete A retrieval failure or unrelated sibling/blob incorrectly cleared", aFacts, bFacts, blocked, err)
	}
	status, err := c.UnitStatus(context.Background(), first.Work.Assignment.RunID, first.Work.Units[0].UnitID)
	if err != nil || len(status.Owners) != 1 || status.Owners[0].State != "uncertain" || status.AttemptsUsed != 1 {
		t.Fatal("uncertainty was retired/refunded/finalized", status, err)
	}
}

func TestDemandRecoveryActualBoundList429RequiresCompleteBodyAndCleanClose(t *testing.T) {
	for _, mode := range []string{"clean", "ordinary-remote-format", "read", "cancel", "close"} {
		t.Run(mode, func(t *testing.T) {
			f, owner, env := drGraph(t)
			ctx := context.Background()
			source, err := f.c.loadManagedCPUSource(ctx, *owner.PreparedSource)
			if err != nil {
				t.Fatal(err)
			}
			profile, _ := contracts.Digest(env.Bundle.KaggleCPU.Profile)
			input := kaggle.ProvisionedCPUInput{Ref: *owner.Input, BundleDigest: owner.BundleDigest, ProfileDigest: profile, Inventory: env.Bundle.Blobs}
			body := &drResponseBody{reader: strings.NewReader(`{}`)}
			switch mode {
			case "ordinary-remote-format":
				body.reader = strings.NewReader("busy")
			case "read":
				body.readFailure = io.ErrUnexpectedEOF
			case "cancel":
				body.readFailure = context.Canceled
			case "close":
				body.closeFailure = errors.New("independent close failure")
			}
			calls := 0
			client := &http.Client{Transport: drRoundTrip(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != "POST" || !strings.HasSuffix(r.URL.Path, "/ListKernelSessionOutput") {
					t.Fatal("unexpected provider operation", r.Method)
				}
				return &http.Response{StatusCode: 429, Header: http.Header{}, Body: body}, nil
			})}
			provider, err := kaggle.NewCPUHTTP(kaggle.CPUHTTPConfig{Endpoint: "https://collection.invalid", Client: client, Authorize: func(*http.Request) error { return nil }, QualifiedInput: &input, KnownExecution: owner.Execution, Source: source, MaxSourceBytes: kaggle.MaxPreparedSourceBytes, MaxOutputBytes: 1 << 20, Owner: owner.Execution.Owner, Slug: owner.Execution.Slug})
			if err != nil {
				t.Fatal(err)
			}
			msDue(t, f.c, owner.ID)
			claim, action, err := f.c.managedClaimOwner(ctx, fixedCPUPlannedKind, owner.ID)
			if err != nil || action != "collect" {
				t.Fatal(action, err)
			}
			_, failure := f.c.CollectManagedOutputs(ctx, claim, provider)
			if failure == nil || calls != 1 {
				t.Fatal("actual bound list failure missing", failure, calls)
			}
			if mode == "cancel" && !errors.Is(failure, context.Canceled) {
				t.Fatal("nested cancellation lost")
			}
			if mode == "read" && !errors.Is(failure, io.ErrUnexpectedEOF) {
				t.Fatal("nested body read lost")
			}
			_, _ = f.c.managedFinish(ctx, claim, nil, failure)
			var facts int
			if err = f.c.db.QueryRow("SELECT count(*) FROM managed_collection_blocks WHERE owner_id=?", owner.ID).Scan(&facts); err != nil {
				t.Fatal(err)
			}
			qualified := mode == "clean" || mode == "ordinary-remote-format"
			if (facts > 0) != qualified {
				t.Fatal("nested read/cancel/close manufactured retrieval authority", mode, facts)
			}
			_, err = drNext(t, f, "actual-http")
			if qualified && err != nil {
				t.Fatal("clean actual response did not permit bounded D", err)
			}
			if !qualified && !errors.Is(err, ErrFiniteUnavailable) {
				t.Fatal("incomplete actual response permitted overlap", err)
			}
		})
	}
}
