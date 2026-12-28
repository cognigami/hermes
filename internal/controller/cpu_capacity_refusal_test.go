package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

type cfrFixture struct {
	f      *fcFixture
	owner  ManagedSession
	plan   kaggle.StagePlan
	result kaggle.SubmissionResult
}

func cfrPrepare(t *testing.T, f *fcFixture, owner ManagedSession, envelope contracts.FiniteBundleEnvelope) *cfrFixture {
	t.Helper()
	return cfrPrepareWithMemoryVersion(t, f, owner, envelope, 0)
}
func cfrPrepareWithMemoryVersion(t *testing.T, f *fcFixture, owner ManagedSession, envelope contracts.FiniteBundleEnvelope, version int) *cfrFixture {
	t.Helper()
	ctx := context.Background()
	plan := kaggle.StagePlan{Key: owner.StageKey, Bundle: envelope, WorkersPerSession: owner.WorkersPerSession}
	profile, _ := contracts.Digest(envelope.Bundle.KaggleCPU.Profile)
	input := kaggle.ProvisionedCPUInput{Ref: kaggle.Ref{Owner: "synthetic", Slug: "private-" + owner.ID, Version: 1, Private: true}, BundleDigest: envelope.BundleDigest, ProfileDigest: profile, Inventory: envelope.Bundle.Blobs}
	source, err := kaggle.GenerateNotebook(plan, kaggle.TrustedBootstrapSpec{Input: input, SubmissionKey: owner.SubmissionKey, InputRoot: "/input", AgentPath: "/input/agent", AgentArtifact: f.runtime.Executable, AgentVersion: "inert-fixture", MemoryDiagnosticsVersion: version, Runtimes: []agent.FiniteRuntimeBinding{{Reference: f.runtime, Argv: []string{"/input/runtime"}}}, PrivateRoot: "/private", SavedWorkingRoot: "/working", PublicationRoot: "/working/compact", MetadataDirectory: "/metadata", DeploymentBudgetBytes: 1 << 20, MaxArtifactBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	ref := contracts.Artifact{Digest: source.SHA256, Size: int64(len(source.Text)), MediaType: "text/x-python"}
	if err = f.c.PublishArtifact(ctx, ref.Digest, ref.Size, "", bytes.NewReader([]byte(source.Text))); err != nil {
		t.Fatal(err)
	}
	claim, action, err := f.c.managedClaimOwner(ctx, fixedCPUPlannedKind, owner.ID)
	if err != nil || action != "stage" {
		t.Fatal("original stage claim", err)
	}
	if err = f.c.pinManagedCPUSource(ctx, claim, ref); err != nil {
		t.Fatal(err)
	}
	if _, err = f.c.managedFinish(ctx, claim, func(current *ManagedSession) error {
		current.Input = &input.Ref
		current.Phase = ManagedStaged
		return nil
	}, nil); err != nil {
		t.Fatal(err)
	}
	msDue(t, f.c, owner.ID)
	claim, action, err = f.c.managedClaimOwner(ctx, fixedCPUPlannedKind, owner.ID)
	if err != nil || action != "submit" {
		t.Fatal("original submit claim", err)
	}
	if err = f.c.markCPUSubmitIntent(ctx, claim); err != nil {
		t.Fatal(err)
	}
	owner, err = f.c.ManagedSession(ctx, owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	return &cfrFixture{f, owner, plan, kaggle.SubmissionResult{Key: owner.SubmissionKey, BundleDigest: owner.BundleDigest, Disposition: kaggle.NotDispatched, NoDispatchReason: kaggle.CPUCapacityRefusal, RetryAfter: 30 * time.Millisecond}}
}
func cfrNew(t *testing.T) *cfrFixture {
	t.Helper()
	f := fcNew(t)
	fcSubmit(t, f.c, "capacity-refusal", nil)
	owner, envelope := fcPlan(t, f)
	return cfrPrepare(t, f, owner, envelope)
}
func cfrCommit(t *testing.T, c *Controller, owner ManagedSession, plan kaggle.StagePlan, result kaggle.SubmissionResult) (ManagedSession, error) {
	t.Helper()
	tx, err := c.db.Begin()
	if err != nil {
		return owner, err
	}
	defer tx.Rollback()
	current, err := managedLoad(tx, owner.ID)
	if err != nil {
		return owner, err
	}
	if err = c.retireCPUCapacityRefusal(tx, &current, plan, result); err != nil {
		return owner, err
	}
	current.ActiveInstance = "" // Existing managedFinishAtomic owns this cleanup.
	if err = managedSave(tx, current); err != nil {
		return owner, err
	}
	if err = c.commit(tx, "cpu-capacity-refusal"); err != nil {
		return owner, err
	}
	return current, nil
}
func cfrSnapshots(t *testing.T, f *cfrFixture) (string, string) {
	t.Helper()
	var owners, attempts string
	rows, err := f.f.c.db.Query("SELECT unit_id,assignment_id FROM owners ORDER BY run_id,unit_id")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var unit, owner string
		if err = rows.Scan(&unit, &owner); err != nil {
			t.Fatal(err)
		}
		owners += unit + owner
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	rows, err = f.f.c.db.Query("SELECT unit_id,attempts,reason,data_loss FROM unit_attempts ORDER BY run_id,unit_id")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var unit, reason string
		var used, loss int
		if err = rows.Scan(&unit, &used, &reason, &loss); err != nil {
			t.Fatal(err)
		}
		attempts += string(encoded([]any{unit, used, reason, loss}))
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	return owners, attempts
}
func TestCPUCapacityRefusalRetiresOnlyNeverAdmittedAndKeepsAbsoluteCooldown(t *testing.T) {
	f := cfrNew(t)
	f.result.RetryAfter = 500 * time.Millisecond
	ctx := context.Background()
	original := f.owner
	var opens atomic.Int64
	f.f.c.store.TestObserveOpen = func(string) { opens.Add(1) }
	retired, err := cfrCommit(t, f.f.c, f.owner, f.plan, f.result)
	if err != nil {
		t.Fatal(err)
	}
	if retired.Phase != ManagedClosed || retired.SlotHeld || retired.ExecutionTerminal || retired.CollectionComplete || retired.PreparedSource == nil || *retired.PreparedSource != *original.PreparedSource || retired.Input == nil || *retired.Input != *original.Input {
		t.Fatal("no-execution retirement changed source/input or fabricated execution/collection")
	}
	if ingressCount(t, f.f.c, "owners") != 0 || ingressCount(t, f.f.c, "acceptances") != 0 || ingressCount(t, f.f.c, "candidates") != 0 || ingressCount(t, f.f.c, "execution_reports") != 0 {
		t.Fatal("retirement fabricated ordinary execution evidence")
	}
	for _, member := range f.plan.Bundle.Bundle.Members {
		a := member.Work.Assignment
		var used, loss, reconciled int
		var final []byte
		var proof []byte
		if err = f.f.c.db.QueryRow("SELECT attempts,data_loss FROM unit_attempts WHERE run_id=? AND unit_id=?", a.RunID, a.Units[0].UnitID).Scan(&used, &loss); err != nil || used != 0 || loss != 0 {
			t.Fatal("never-admitted reservation was not refunded exactly", used, loss, err)
		}
		if err = f.f.c.db.QueryRow("SELECT final FROM assignments WHERE id=?", a.AssignmentID).Scan(&final); err != nil || final != nil {
			t.Fatal("refusal invented a worker final", err)
		}
		if err = f.f.c.db.QueryRow("SELECT manifest,reconciled FROM terminal_evidence WHERE assignment_id=?", a.AssignmentID).Scan(&proof, &reconciled); err != nil || reconciled != 1 || !bytes.Contains(proof, []byte(kaggle.CPUCapacityRefusal)) {
			t.Fatal("missing distinct reconciled controller evidence", err)
		}
	}
	retry, err := f.f.c.KaggleCPUCapacityRetryAt(ctx)
	if err != nil || !retry.Equal(retired.NextDue) {
		t.Fatal("global refusal bound missing", retry, err)
	}
	duplicate, err := cfrCommit(t, f.f.c, retired, f.plan, f.result)
	if err != nil || !duplicate.NextDue.Equal(retry) {
		t.Fatal("duplicate proof extended cooldown", err)
	}
	next := f.f.request
	next.RequestID = "after-refusal"
	next.BundleID = "after-refusal"
	if _, err = f.f.c.CreateKaggleCPUSession(ctx, ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, next); err != ErrManagedUnavailable {
		t.Fatal("fresh seal bypassed global cooldown", err)
	}
	bad := next
	bad.MemberLimit = 5
	if _, err = f.f.c.CreateKaggleCPUSession(ctx, ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, bad); !errors.Is(err, ErrFiniteInvalid) {
		t.Fatal("cooldown hid hard authority error", err)
	}
	if _, err = f.f.c.CreateKaggleCPUSession(ctx, ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, f.f.request); err != nil {
		t.Fatal("cooldown blocked original cached authority", err)
	}
	if err = f.f.c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := Open(f.f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	recovered, err := c.KaggleCPUCapacityRetryAt(ctx)
	if err != nil || !recovered.Equal(retry) {
		t.Fatal("restart rebased original cooldown", recovered, err)
	}
	if _, err = cfrCommit(t, c, retired, f.plan, f.result); err != nil {
		t.Fatal("exact no-execution proof failed after restart", err)
	}
	if err = c.ConfigureKaggleCPUPlanning(ctx, f.f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.f.runtime}); err != nil {
		t.Fatal(err)
	}
	standingCPUWaitUntil(t, retry.Add(time.Millisecond))
	newer, err := c.CreateKaggleCPUSession(ctx, ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, next)
	if err != nil || newer.ID == retired.ID {
		t.Fatal("new owner could not seal after original cooldown", err)
	}
	for _, member := range f.plan.Bundle.Bundle.Members {
		var used int
		a := member.Work.Assignment
		if err = c.db.QueryRow("SELECT attempts FROM unit_attempts WHERE run_id=? AND unit_id=?", a.RunID, a.Units[0].UnitID).Scan(&used); err != nil || used != 1 {
			t.Fatal("new admission used the wrong remaining attempt budget", used, err)
		}
	}
	// Duplicate proof must not refund or delete the NEW owner's reservation.
	if _, err = cfrCommit(t, c, retired, f.plan, f.result); err != nil {
		t.Fatal(err)
	}
	if ingressCount(t, c, "owners") != 2 {
		t.Fatal("old duplicate proof released new owners")
	}
	if opens.Load() != 0 {
		t.Fatal("refusal retirement opened an artifact payload")
	}
}
func TestCPUCapacityRefusalRejectsContradictionsBeforeRelease(t *testing.T) {
	for _, mode := range []string{"reason", "retry", "execution", "candidate", "stale", "foreign", "source", "receipt", "report", "grant", "resource", "published-candidate", "final"} {
		t.Run(mode, func(t *testing.T) {
			f := cfrNew(t)
			ctx := context.Background()
			current, result := managedOwnerCopy(f.owner), f.result
			a := f.plan.Bundle.Bundle.Members[0].Work.Assignment
			switch mode {
			case "reason":
				result.NoDispatchReason = "generic absence"
			case "retry":
				result.RetryAfter = 0
			case "execution":
				result.Execution = &kaggle.Ref{Owner: "synthetic", Slug: "execution", Version: 1, Private: true}
			case "candidate":
				result.CandidateExecution = &kaggle.Ref{Owner: "synthetic", Slug: "candidate", Version: 1, Private: true}
			case "stale":
				current.OperationRevision--
			case "foreign":
				current.BundleDigest = contracts.Hash([]byte("foreign"))
			case "source":
				current.PreparedSource = nil
			case "receipt":
				if _, err := f.f.c.db.Exec("UPDATE assignments SET receipt=1 WHERE id=?", a.AssignmentID); err != nil {
					t.Fatal(err)
				}
			case "report":
				if _, err := f.f.c.db.Exec("INSERT INTO execution_reports VALUES(?,'owned',?)", a.AssignmentID, []byte(`{"synthetic":true}`)); err != nil {
					t.Fatal(err)
				}
			case "grant":
				if _, err := f.f.c.db.Exec("INSERT INTO assignment_controls VALUES(?,1,?,1,1)", a.AssignmentID, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
					t.Fatal(err)
				}
			case "resource":
				if _, err := f.f.c.db.Exec("INSERT INTO resource_failures VALUES(?,?,?,1,0,1,0,0,1,?,?)", a.RunID, a.Units[0].UnitID, a.AssignmentID, time.Now().UTC().Format(time.RFC3339Nano), []byte(`{}`)); err != nil {
					t.Fatal(err)
				}
			case "published-candidate":
				member := f.plan.Bundle.Bundle.Members[0]
				candidate, data := singleCandidate(*a, member.Work.Units[0])
				artifact := candidate.Files[0].Artifact
				if err := f.f.c.PublishFiniteArtifact(ctx, f.owner.BundleDigest, member.AssignmentDigest, a.AssignmentID, artifact.Digest, artifact.Size, bytes.NewReader(data)); err != nil {
					t.Fatal(err)
				}
				if _, err := f.f.c.ImportFiniteCandidate(ctx, f.owner.BundleDigest, contracts.CandidateReport{Receipt: finiteReceipt(*a, "refusal-contradicting-candidate"), Candidate: candidate}); err != nil {
					t.Fatal(err)
				}
			case "final":
				if _, err := f.f.c.ImportFiniteFinal(ctx, finiteNoStart(f.plan.Bundle, f.plan.Bundle.Bundle.Members[0])); err != nil {
					t.Fatal(err)
				}
			}
			owners, attempts := cfrSnapshots(t, f)
			terminal := ingressCount(t, f.f.c, "terminal_evidence")
			tx, err := f.f.c.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			err = f.f.c.retireCPUCapacityRefusal(tx, &current, f.plan, result)
			tx.Rollback()
			if err == nil {
				t.Fatal("contradictory refusal was accepted", mode)
			}
			afterOwners, afterAttempts := cfrSnapshots(t, f)
			if owners != afterOwners || attempts != afterAttempts || ingressCount(t, f.f.c, "terminal_evidence") != terminal {
				t.Fatal("rejected proof changed ownership/attempt/evidence")
			}
		})
	}
}
func TestCPUCapacityRefusalSQLFaultRollsBackWholeCallerTransaction(t *testing.T) {
	for _, mode := range []string{"second-member", "precommit", "postcommit"} {
		t.Run(mode, func(t *testing.T) {
			f := cfrNew(t)
			owners, attempts := cfrSnapshots(t, f)
			failure := errors.New("synthetic refusal commit failure")
			if mode == "second-member" {
				id := f.plan.Bundle.Bundle.Members[1].Work.Assignment.AssignmentID
				if _, err := f.f.c.db.Exec("CREATE TRIGGER refusal_fault BEFORE INSERT ON terminal_evidence WHEN NEW.assignment_id='" + id + "' BEGIN SELECT RAISE(ABORT,'synthetic refusal member SQL failure'); END"); err != nil {
					t.Fatal(err)
				}
			} else {
				f.f.c.testCommitBoundary = func(operation string, committed bool) error {
					if operation == "cpu-capacity-refusal" && committed == (mode == "postcommit") {
						return failure
					}
					return nil
				}
				defer func() { f.f.c.testCommitBoundary = nil }()
			}
			_, err := cfrCommit(t, f.f.c, f.owner, f.plan, f.result)
			if err == nil {
				t.Fatal("SQL failure hidden")
			}
			f.f.c.testCommitBoundary = nil
			if mode == "postcommit" {
				if err != failure {
					t.Fatal(err)
				}
				current, loadErr := f.f.c.ManagedSession(context.Background(), f.owner.ID)
				if loadErr != nil || current.Phase != ManagedClosed {
					t.Fatal("lost committed reply lost retirement", loadErr)
				}
				if _, retryErr := cfrCommit(t, f.f.c, current, f.plan, f.result); retryErr != nil {
					t.Fatal("committed refusal replay failed", retryErr)
				}
				return
			}
			afterOwners, afterAttempts := cfrSnapshots(t, f)
			if owners != afterOwners || attempts != afterAttempts || ingressCount(t, f.f.c, "terminal_evidence") != 0 {
				t.Fatal("failed refusal partially released first member")
			}
			current, loadErr := f.f.c.ManagedSession(context.Background(), f.owner.ID)
			if loadErr != nil || current.Phase != ManagedSubmitting || !current.SlotHeld {
				t.Fatal("failed retirement changed original owner", loadErr)
			}
		})
	}
}
func TestCPUCapacityRefusalAtomicFinishRollsBackMemberFault(t *testing.T) {
	f := cfrNew(t)
	ctx := context.Background()
	owners, attempts := cfrSnapshots(t, f)
	second := f.plan.Bundle.Bundle.Members[1].Work.Assignment.AssignmentID
	if _, err := f.f.c.db.Exec("CREATE TRIGGER refusal_atomic_fault BEFORE INSERT ON terminal_evidence WHEN NEW.assignment_id='" + second + "' BEGIN SELECT RAISE(ABORT,'synthetic atomic refusal member failure'); END"); err != nil {
		t.Fatal(err)
	}
	var helperFailure error
	_, err := f.f.c.managedFinishAtomic(ctx, f.owner, func(tx *sql.Tx, current *ManagedSession) error {
		helperFailure = f.f.c.retireCPUCapacityRefusal(tx, current, f.plan, f.result)
		return helperFailure
	}, kaggle.ErrCPUCapacityRefused)
	if helperFailure == nil || !strings.Contains(helperFailure.Error(), "synthetic atomic refusal member failure") || !errors.Is(err, helperFailure) || !errors.Is(err, kaggle.ErrCPUCapacityRefused) {
		t.Fatal("atomic finish lost SQL/helper or operation-error siblings", err)
	}
	afterOwners, afterAttempts := cfrSnapshots(t, f)
	if owners != afterOwners || attempts != afterAttempts || ingressCount(t, f.f.c, "terminal_evidence") != 0 || ingressCount(t, f.f.c, "allocation_reservations") != len(f.plan.Bundle.Bundle.Members) {
		t.Fatal("atomic finish committed a rejected helper's first-member release")
	}
	var refused bool
	if err = f.f.c.db.QueryRow("SELECT capacity_refused FROM managed_sessions WHERE id=?", f.owner.ID).Scan(&refused); err != nil || refused {
		t.Fatal("failed atomic finish committed the private refusal flag", err)
	}
	current, err := f.f.c.ManagedSession(ctx, f.owner.ID)
	if err != nil || !bytes.Equal(encoded(current), encoded(f.owner)) {
		t.Fatal("rejected atomic finish changed the original claim/owner", err)
	}
}

func TestCPUCapacityRefusalAtomicFinishDoesNotRenewElapsedCooldown(t *testing.T) {
	f := cfrNew(t)
	ctx := context.Background()
	f.result.RetryAfter = time.Millisecond
	var originalRetryAt time.Time
	retired, err := f.f.c.managedFinishAtomic(ctx, f.owner, func(tx *sql.Tx, current *ManagedSession) error {
		if err := f.f.c.retireCPUCapacityRefusal(tx, current, f.plan, f.result); err != nil {
			return err
		}
		originalRetryAt = current.NextDue
		// Deliberately cross the owned metadata callback's original bound, not
		// a production timer hook. Closing an owner needs no advancer retry.
		standingCPUWaitUntil(t, originalRetryAt.Add(time.Millisecond))
		return nil
	}, kaggle.ErrCPUCapacityRefused)
	if !errors.Is(err, kaggle.ErrCPUCapacityRefused) || retired.Phase != ManagedClosed || !retired.NextDue.Equal(originalRetryAt) {
		t.Fatal("atomic finish renewed an elapsed no-execution cooldown", err)
	}
	retry, err := f.f.c.KaggleCPUCapacityRetryAt(ctx)
	if err != nil || !retry.Equal(originalRetryAt) {
		t.Fatal("durable global cooldown changed after callback delay", retry, err)
	}
	if _, err = cfrCommit(t, f.f.c, retired, f.plan, f.result); err != nil {
		t.Fatal("original proof became inconsistent after elapsed atomic finish", err)
	}
}

func TestCPUCapacityRefusalPreservesPriorAccountingAndOtherRetainedCandidate(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	fcSubmit(t, f.c, "refusal-independent-history", nil)
	f.request.MemberLimit = 1
	a, ae := fcPlan(t, f)
	f.request.RequestID = "unrelated-retained-owner"
	f.request.BundleID = "unrelated-retained-owner"
	b, be := fcPlan(t, f)
	first := cfrPrepare(t, f, a, ae)
	// The ledger contains two prior used attempts plus this never-admitted
	// reservation. No terminal evidence here claims those older attempts unused.
	original := ae.Bundle.Members[0].Work.Assignment
	if _, err := f.c.db.Exec("UPDATE unit_attempts SET attempts=3,data_loss=1 WHERE run_id=? AND unit_id=?", original.RunID, original.Units[0].UnitID); err != nil {
		t.Fatal(err)
	}
	member := be.Bundle.Members[0]
	assignment := member.Work.Assignment
	candidate, data := singleCandidate(*assignment, member.Work.Units[0])
	artifact := candidate.Files[0].Artifact
	if err := f.c.PublishFiniteArtifact(ctx, be.BundleDigest, member.AssignmentDigest, assignment.AssignmentID, artifact.Digest, artifact.Size, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.c.ImportFiniteCandidate(ctx, be.BundleDigest, contracts.CandidateReport{Receipt: finiteReceipt(*assignment, "other-retained-candidate"), Candidate: candidate}); err != nil {
		t.Fatal(err)
	}
	var before []byte
	var state string
	var attempts int
	if err := f.c.db.QueryRow("SELECT manifest,state,attempts FROM candidates WHERE assignment_id=?", assignment.AssignmentID).Scan(&before, &state, &attempts); err != nil {
		t.Fatal(err)
	}
	if _, err := cfrCommit(t, f.c, first.owner, first.plan, first.result); err != nil {
		t.Fatal(err)
	}
	var used, loss int
	if err := f.c.db.QueryRow("SELECT attempts,data_loss FROM unit_attempts WHERE run_id=? AND unit_id=?", original.RunID, original.Units[0].UnitID).Scan(&used, &loss); err != nil || used != 2 || loss != 1 {
		t.Fatal("retirement refunded earlier accounting or erased recorded loss", used, loss, err)
	}
	var after []byte
	var afterState string
	var afterAttempts int
	if err := f.c.db.QueryRow("SELECT manifest,state,attempts FROM candidates WHERE assignment_id=?", assignment.AssignmentID).Scan(&after, &afterState, &afterAttempts); err != nil || !bytes.Equal(before, after) || state != afterState || attempts != afterAttempts {
		t.Fatal("retirement rewrote another owner's retained candidate", err)
	}
	var retainedOwner string
	if err := f.c.db.QueryRow("SELECT assignment_id FROM owners WHERE run_id=? AND unit_id=?", assignment.RunID, assignment.Units[0].UnitID).Scan(&retainedOwner); err != nil || retainedOwner != assignment.AssignmentID {
		t.Fatal("independent retained ownership changed", err)
	}
	other, err := f.c.ManagedSession(ctx, b.ID)
	if err != nil || !bytes.Equal(encoded(other), encoded(b)) {
		t.Fatal("independent managed owner changed", err)
	}
}

func TestCPUCapacityRefusalGlobalMaximumNotLatestOwner(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	fcSubmit(t, f.c, "global-cooldown", nil)
	f.request.MemberLimit = 1
	a, ae := fcPlan(t, f)
	f.request.RequestID = "second-owned-slot"
	f.request.BundleID = "second-owned-slot"
	b, be := fcPlan(t, f)
	first, second := cfrPrepare(t, f, a, ae), cfrPrepare(t, f, b, be)
	first.result.RetryAfter = time.Second
	second.result.RetryAfter = 30 * time.Millisecond
	older, err := cfrCommit(t, f.c, first.owner, first.plan, first.result)
	if err != nil {
		t.Fatal(err)
	}
	newer, err := cfrCommit(t, f.c, second.owner, second.plan, second.result)
	if err != nil {
		t.Fatal(err)
	}
	retry, err := f.c.KaggleCPUCapacityRetryAt(ctx)
	if err != nil || !retry.Equal(older.NextDue) || !retry.After(newer.NextDue) {
		t.Fatal("newer short refusal bypassed older global cooldown", retry, err)
	}
	rows, err := f.c.db.Query(`EXPLAIN QUERY PLAN SELECT next_due FROM managed_sessions WHERE capacity_refused=1 AND provider_kind=? ORDER BY next_due DESC,id DESC LIMIT 1`, fixedCPUPlannedKind)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	indexed := false
	for rows.Next() {
		var id, parent, unused int
		var detail string
		if err = rows.Scan(&id, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		indexed = indexed || strings.Contains(detail, "managed_cpu_capacity_retry")
	}
	if err = rows.Err(); err != nil || !indexed {
		t.Fatal("global cooldown metadata lookup lost index", err)
	}
}
