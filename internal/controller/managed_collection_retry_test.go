package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func collectionCPUReady(t *testing.T, f *cmFixture) {
	t.Helper()
	f.correlate.Store(1)
	for range 3 {
		if _, err := cmAdvance(t, f.f.c, f, f.setup, f.f.c.CollectManagedOutputs); err != nil {
			t.Fatal(err)
		}
	}
}

func TestManagedCollectionEntryRetryAfterSurvivesRestart(t *testing.T) {
	for _, kind := range []string{"candidate_metadata", "blob", "final_metadata", "final_dependency"} {
		t.Run(kind, func(t *testing.T) {
			f := cmNew(t)
			collectionCPUReady(t, f)
			m := f.env.Bundle.Members[0]
			candidate, data := singleCandidate(*m.Work.Assignment, m.Work.Units[0])
			digest, _ := contracts.Digest(candidate)
			name := "compact/candidates/" + digest + ".json"
			blob := "compact/blobs/" + candidate.Files[0].Artifact.Digest
			f.files[name] = encoded(contracts.CandidateReport{Receipt: finiteReceipt(*m.Work.Assignment, "entry-retry"), Candidate: candidate})
			f.files[blob] = data
			f.names = []string{name}
			f.failBlob = name
			if kind == "blob" {
				f.failBlob = blob
			}
			if kind == "final_metadata" || kind == "final_dependency" {
				inventory := finiteNoStart(f.env, m)
				inventory.Reconciliation.ProcessStarted = true
				inventory.Reconciliation.Started = []string{candidate.UnitID}
				inventory.Reconciliation.CandidateDigests = []string{digest}
				inventory.Final.NeverStarted = nil
				inventory.Final.Completed = []string{candidate.UnitID}
				final := "compact/finals/" + m.AssignmentDigest + ".json"
				f.files[final] = encoded(inventory)
				f.names = []string{final}
				if kind == "final_metadata" {
					f.failBlob = final
				}
			}
			var calls atomic.Int64
			setup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, source *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				cfg, err := f.setup(ctx, owner, plan, source)
				client := *cfg.Client
				base := client.Transport
				client.Transport = cmRoundTripper(func(r *http.Request) (*http.Response, error) {
					calls.Add(1)
					response, err := base.RoundTrip(r)
					if response != nil && response.StatusCode == http.StatusTooManyRequests {
						response.Header.Set("Retry-After", "60")
					}
					return response, err
				})
				cfg.Client = &client
				return cfg, err
			}
			before := time.Now()
			owner, err := cmAdvance(t, f.f.c, f, setup, f.f.c.CollectManagedOutputs)
			var remote *kaggle.CPUHTTPError
			if !errors.As(err, &remote) || remote.Status != 429 || !managedCPUCommittedPending(err) || owner.NextDue.Before(before.Add(time.Minute)) || owner.Cursor != "" || owner.CollectionComplete {
				t.Fatal("entry throttle lost normal durable deferral", owner, err)
			}
			ack, err := f.f.c.FiniteAcknowledgment(context.Background(), owner.BundleDigest)
			if err != nil || finiteRawCount(ack) != 0 || ingressCount(t, f.f.c, "owners") != len(f.env.Bundle.Members) {
				t.Fatal("throttle fabricated raw/final handoff", ack, err)
			}
			for _, member := range ack.Members {
				if member.FinalDigest != "" {
					t.Fatal("throttle fabricated final", ack)
				}
			}
			if err = f.f.c.Close(); err != nil {
				t.Fatal(err)
			}
			reopened, err := Open(f.f.cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			retained, err := reopened.ManagedSession(context.Background(), owner.ID)
			if err != nil || !retained.NextDue.Equal(owner.NextDue) || retained.Execution == nil || *retained.Execution != *owner.Execution || retained.BundleDigest != owner.BundleDigest || *retained.PreparedSource != *owner.PreparedSource {
				t.Fatal("restart changed exact collection authority/delay", retained, err)
			}
			count := calls.Load()
			if _, err = reopened.advanceKaggleCPUOwner(context.Background(), owner.ID, setup, reopened.CollectManagedOutputs); err != ErrManagedUnavailable || calls.Load() != count || f.saves.Load() != 1 {
				t.Fatal("entry Retry-After allowed early provider IO/resubmission", err)
			}
		})
	}
}

func TestManagedCollectionPartialCandidateReusesVerifiedBlobAfterRestart(t *testing.T) {
	f := cmNew(t)
	collectionCPUReady(t, f)
	m := f.env.Bundle.Members[0]
	candidate, data := singleCandidate(*m.Work.Assignment, m.Work.Units[0])
	second := []byte("second synthetic candidate file")
	candidate.Files = append(candidate.Files, contracts.ResultFile{Path: "second.txt", Artifact: contracts.Artifact{Digest: contracts.Hash(second), Size: int64(len(second)), MediaType: "text/plain"}})
	digest, _ := contracts.Digest(candidate)
	name := "compact/candidates/" + digest + ".json"
	firstBlob := "compact/blobs/" + candidate.Files[0].Artifact.Digest
	secondBlob := "compact/blobs/" + candidate.Files[1].Artifact.Digest
	f.files[name] = encoded(contracts.CandidateReport{Receipt: finiteReceipt(*m.Work.Assignment, "partial-candidate"), Candidate: candidate})
	f.files[firstBlob], f.files[secondBlob] = data, second
	f.names, f.failBlob = []string{name}, secondBlob
	owner, err := cmAdvance(t, f.f.c, f, f.setup, f.f.c.CollectManagedOutputs)
	var remote *kaggle.CPUHTTPError
	if !errors.As(err, &remote) || remote.Status != 429 || owner.Cursor != "" || f.blobReads.Load() != 2 {
		t.Fatal("missing bounded partial-candidate failure", owner, err)
	}
	ack, err := f.f.c.FiniteAcknowledgment(context.Background(), owner.BundleDigest)
	if err != nil || finiteRawCount(ack) != 0 {
		t.Fatal("incomplete candidate ACKed", ack, err)
	}
	if err = f.f.c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f.f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var opens int
	reopened.store.TestObserveOpen = func(digest string) {
		if digest == candidate.Files[0].Artifact.Digest {
			opens++
		}
	}
	f.failBlob = ""
	owner, err = cmAdvance(t, reopened, f, f.setup, reopened.CollectManagedOutputs)
	if err != nil || f.blobReads.Load() != 3 || opens != 0 || owner.CollectionComplete || owner.Execution == nil || owner.Execution.Version != 7 || f.saves.Load() != 1 {
		t.Fatal("verified prefix was reopened/redownloaded or execution changed", owner, f.blobReads.Load(), opens, err)
	}
	ack, err = reopened.FiniteAcknowledgment(context.Background(), owner.BundleDigest)
	if err != nil || finiteRawCount(ack) != 1 || ingressCount(t, reopened, "acceptances") != 0 || ingressCount(t, reopened, "ingress_transfers") != 0 {
		t.Fatal("ordinary raw publication/join changed", ack, err)
	}
	var received int64
	if err = reopened.db.QueryRow("SELECT bytes FROM assignment_output WHERE assignment_id=?", candidate.AssignmentID).Scan(&received); err != nil || received != int64(len(data)+len(second)) {
		t.Fatal("original member output credit lost/doubled", received, err)
	}
}

func ScenarioManagedCollectionRetainedBlobStillRequiresOriginalScopeAndSize(t *testing.T, constructors HTTPConstructors) {
	for _, kind := range []string{"size", "path", "member", "catalog_only", "unregistered"} {
		t.Run(kind, func(t *testing.T) {
			f := newFiniteFixture(t, constructors)
			owner, envelope := mcOwner(t, f)
			p := mcFake()
			owner.Execution = &p.execution
			m := envelope.Bundle.Members[0]
			candidate, data := singleCandidate(*m.Work.Assignment, m.Work.Units[0])
			file := candidate.Files[0].Artifact
			ctx := context.Background()
			var err error
			switch kind {
			case "catalog_only":
				err = f.c.PublishArtifact(ctx, file.Digest, file.Size, "", bytes.NewReader(data))
			case "unregistered":
				err = f.c.store.Publish(ctx, file.Digest, file.Size, bytes.NewReader(data))
			default:
				err = f.c.PublishFiniteArtifact(ctx, owner.BundleDigest, m.AssignmentDigest, candidate.AssignmentID, file.Digest, file.Size, bytes.NewReader(data))
			}
			if err != nil {
				t.Fatal(err)
			}
			report := contracts.CandidateReport{Receipt: finiteReceipt(*m.Work.Assignment, "retained-scope"), Candidate: candidate}
			if kind == "size" {
				report.Candidate.Files[0].Artifact.Size++
			}
			if kind == "member" {
				report.AssignmentID = envelope.Bundle.Members[1].Work.Assignment.AssignmentID
			}
			digest, _ := contracts.Digest(report.Candidate)
			name := "candidates/" + digest + ".json"
			if kind == "path" {
				name = "candidates/" + contracts.Hash([]byte("different")) + ".json"
			}
			p.files["blobs/"+file.Digest] = data
			ack, err := f.c.FiniteAcknowledgment(ctx, envelope.BundleDigest)
			if err != nil {
				t.Fatal(err)
			}
			ack, err = f.c.importManagedCandidate(ctx, owner, p, envelope, ack, name, report)
			if kind == "catalog_only" || kind == "unregistered" {
				if err != nil || finiteRawCount(ack) != 1 || p.opens["blobs/"+file.Digest] != 1 {
					t.Fatal("unlinked/unregistered blob bypassed ordinary ingress", ack, p.opens, err)
				}
			} else if err == nil || finiteRawCount(ack) != 0 || len(p.opens) != 0 {
				t.Fatal("retained bytes bypassed candidate scope/size", ack, p.opens, err)
			}
		})
	}
}

func TestManagedCollectionOriginalUnitInputsUseLocalAdmittedIngress(t *testing.T) {
	for _, kind := range []string{"retained_inputs", "other_unit_input", "wrong_size", "capacity"} {
		t.Run(kind, func(t *testing.T) {
			f := fcNew(t)
			ctx := context.Background()
			var inputs []contracts.Artifact
			bodies := map[string][]byte{}
			for i := range 71 {
				body := []byte(fmt.Sprintf("original synthetic unit input %d", i))
				ref := contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "text/plain"}
				if err := f.c.PublishArtifact(ctx, ref.Digest, ref.Size, "", bytes.NewReader(body)); err != nil {
					t.Fatal(err)
				}
				inputs = append(inputs, ref)
				bodies[ref.Digest] = body
			}
			fcSubmit(t, f.c, "local-inputs", func(s *contracts.Submission) { s.Units[0].Inputs = inputs })
			owner, envelope := fcPlan(t, f)
			owner = drPrepared(t, f, owner, envelope)
			msDue(t, f.c, owner.ID)
			claim, action, err := f.c.managedClaimOwner(ctx, fixedCPUPlannedKind, owner.ID)
			if err != nil || action != "collect" {
				t.Fatal(action, err)
			}
			var member contracts.FiniteMember
			for _, m := range envelope.Bundle.Members {
				hasInputs := len(m.Work.Units[0].Inputs) != 0
				if hasInputs == (kind != "other_unit_input") {
					member = m
					break
				}
			}
			candidate, result := singleCandidate(*member.Work.Assignment, member.Work.Units[0])
			newFile := candidate.Files[0]
			candidate.Files = nil
			for i, input := range inputs {
				candidate.Files = append(candidate.Files, contracts.ResultFile{Path: fmt.Sprintf("inputs/%d.txt", i), Artifact: input})
			}
			candidate.Files = append(candidate.Files, newFile)
			if kind == "wrong_size" {
				candidate.Files[0].Artifact.Size++
			}
			digest, _ := contracts.Digest(candidate)
			name := "candidates/" + digest + ".json"
			p := mcFake()
			p.execution = *claim.Execution
			p.files[name] = encoded(contracts.CandidateReport{Receipt: finiteReceipt(*member.Work.Assignment, "original-inputs"), Candidate: candidate})
			for digest, body := range bodies {
				p.files["blobs/"+digest] = body
			}
			p.files["blobs/"+newFile.Artifact.Digest] = result
			p.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{{Path: name}}}}}
			if kind == "capacity" {
				for range f.cfg.ResourcePolicy.TransferSlots {
					_, release, err := f.c.BeginArtifactTransfer(ctx, "")
					if err != nil {
						t.Fatal(err)
					}
					defer release()
				}
			}
			_, err = f.c.CollectManagedOutputs(ctx, claim, &drProvider{p})
			// Foreign-unit inputs require all remote bytes. Resume bounded CPU
			// turns rather than assuming 72 payloads fit one scheduling quantum.
			for slice := 0; kind == "other_unit_input" && err == nil && slice < 16; slice++ {
				ack, ackErr := f.c.FiniteAcknowledgment(ctx, envelope.BundleDigest)
				if ackErr != nil {
					t.Fatal(ackErr)
				}
				if finiteRawCount(ack) == 1 {
					break
				}
				if _, finishErr := f.c.managedFinish(ctx, claim, nil, nil); finishErr != nil {
					t.Fatal(finishErr)
				}
				msDue(t, f.c, owner.ID)
				claim, action, err = f.c.managedClaimOwner(ctx, fixedCPUPlannedKind, owner.ID)
				if err != nil || action != "collect" {
					t.Fatal("resumed original collection claim", action, err)
				}
				_, err = f.c.CollectManagedOutputs(ctx, claim, &drProvider{p})
			}
			var blobOpens int
			for name, count := range p.opens {
				if len(name) > 6 && name[:6] == "blobs/" {
					blobOpens += count
				}
			}
			ack, ackErr := f.c.FiniteAcknowledgment(ctx, envelope.BundleDigest)
			if ackErr != nil {
				t.Fatal(ackErr)
			}
			if kind == "wrong_size" || kind == "capacity" {
				if err == nil || blobOpens != 0 || finiteRawCount(ack) != 0 {
					t.Fatal("local input bypassed size/admission", ack, blobOpens, err)
				}
				if kind == "capacity" && !errors.Is(err, ErrControllerCapacity) {
					t.Fatal("local ingress lost capacity refusal", err)
				}
				return
			}
			wantOpens := 1
			if kind == "other_unit_input" {
				wantOpens = len(candidate.Files)
			}
			if err != nil || blobOpens != wantOpens || finiteRawCount(ack) != 1 || p.lists != 1 {
				t.Fatal("exact unit inputs did not use only their admitted local bytes", blobOpens, wantOpens, ack, err)
			}
			var count int
			var received int64
			if err = f.c.db.QueryRow("SELECT count(*),sum(size) FROM assignment_output_blobs WHERE assignment_id=?", candidate.AssignmentID).Scan(&count, &received); err != nil {
				t.Fatal(err)
			}
			var expected int64
			for _, file := range candidate.Files {
				expected += file.Artifact.Size
			}
			if count != len(candidate.Files) || received != expected || ingressCount(t, f.c, "ingress_transfers") != 0 || ingressCount(t, f.c, "acceptances") != 0 {
				t.Fatal("local-source ingress changed original output accounting/join/raw semantics", count, received, expected)
			}
		})
	}
}

func ScenarioManagedCollectionCheckpointFailurePreservesEarlierEntryFailure(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	_, envelope := mcOwner(t, f)
	p := mcFake()
	mcReady(t, f.c, p)
	candidate := "candidates/" + contracts.Hash([]byte("unreadable metadata")) + ".json"
	localFailure := errors.New("independent local metadata read failure")
	listingFailure := &kaggle.CPUHTTPError{Status: 429, RetryAfter: time.Minute}
	p.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{{Path: candidate}, {Path: "bundle.json"}}, RetryAfter: time.Minute}, err: listingFailure}}
	var held *sql.Tx
	p.openHook = func(ctx context.Context, name string) (io.ReadCloser, error) {
		if name == candidate {
			return nil, localFailure
		}
		if name != "bundle.json" {
			t.Fatal("unexpected sibling", name)
		}
		// Occupy the controller's single SQL connection after the good sibling
		// opens. Its real checkpoint must expire, not a fabricated helper error.
		var err error
		held, err = f.c.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		return io.NopCloser(bytes.NewReader(encoded(envelope))), nil
	}
	collect := func(ctx context.Context, owner ManagedSession, provider kaggle.Provider) (ManagedCollectionProgress, error) {
		defer func() {
			if held != nil {
				if err := held.Rollback(); err != nil {
					t.Fatal(err)
				}
			}
		}()
		return f.c.CollectManagedOutputs(ctx, owner, provider)
	}
	owner, err := mcStep(t, f.c, p, collect)
	if !errors.Is(err, localFailure) || !errors.Is(err, listingFailure) || !errors.Is(err, context.DeadlineExceeded) || managedCPUCommittedPending(err) {
		t.Fatal("later checkpoint failure hid an earlier independent entry failure", err)
	}
	if p.opens[candidate] != 1 || p.opens["bundle.json"] != 1 || owner.Cursor != "" || owner.CollectionComplete {
		t.Fatal("mixed-page regression missed checkpoint branch or advanced cursor", p.opens, owner)
	}
}

func TestManagedCollectionRetryAfterRetainsJoinedCauses(t *testing.T) {
	local := errors.New("independent local close failure")
	first := &kaggle.CPUHTTPError{Status: 429, RetryAfter: time.Second}
	second := &kaggle.CPUHTTPError{Status: 429, RetryAfter: time.Minute}
	err := errors.Join(fmt.Errorf("metadata: %w", first), fmt.Errorf("blob: %w", second), local, io.ErrUnexpectedEOF)
	if managedCollectionRetryAfter(err) != time.Minute || !errors.Is(err, local) || cleanCollection429(err) {
		t.Fatal("joined retry hints changed independent failure classification", err)
	}
}
