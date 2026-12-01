package controller

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// All runtime bytes and lifecycle reports here are supplied synthetic fixtures.
// Native validator children verify actual published result bytes; neither the
// inert Linux runtime nor a provider application is executed by these tests.
var crTwoSlots = ManagedConfig{MaxSessions: 2, WorkersPerSession: 1}

func crSubmit(t *testing.T, c *Controller, run string, names ...string) {
	t.Helper()
	fcSubmit(t, c, run, func(s *contracts.Submission) {
		s.Units = nil
		p := contracts.Package{SchemaVersion: 1, PackageID: "fixed-package"}
		for _, name := range names {
			u := contracts.Unit{SchemaVersion: 1, UnitID: name, SpecDigest: contracts.Hash([]byte(name)), Operation: "synthetic-v1", Runtime: "synthetic-v1", Validator: "synthetic-v1"}
			s.Units = append(s.Units, u)
			p.Units = append(p.Units, contracts.UnitRef{UnitID: name, SpecDigest: u.SpecDigest})
		}
		s.Packages = []contracts.Package{p}
	})
}
func crBundle(t *testing.T, c *Controller, request KaggleCPUPlanRequest) (ManagedSession, contracts.FiniteBundleEnvelope) {
	t.Helper()
	owner, err := c.CreateKaggleCPUSession(context.Background(), crTwoSlots, request)
	if err != nil {
		t.Fatal(err)
	}
	env, err := c.FiniteBundle(context.Background(), owner.BundleID)
	if err != nil || env.Validate() != nil {
		t.Fatal("invalid original sealed CPU bundle", err)
	}
	return owner, env
}
func crPublish(t *testing.T, c *Controller, env contracts.FiniteBundleEnvelope, member contracts.FiniteMember, index int) string {
	t.Helper()
	a := *member.Work.Assignment
	candidate, body := singleCandidate(a, member.Work.Units[index])
	report := contracts.CandidateReport{Receipt: finiteReceipt(a, "raw-"+candidate.UnitID), Candidate: candidate}
	ref := candidate.Files[0].Artifact
	if err := c.PublishFiniteArtifact(context.Background(), env.BundleDigest, member.AssignmentDigest, a.AssignmentID, ref.Digest, ref.Size, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	ack, err := c.ImportFiniteCandidate(context.Background(), env.BundleDigest, report)
	if err != nil || finiteRawCount(ack) == 0 {
		t.Fatal("bound raw publication failed", err)
	}
	digest, err := contracts.Digest(candidate)
	if err != nil {
		t.Fatal(err)
	}
	return digest
}

// Reuse the existing native isolated validator helper, including pinned-unit,
// result hash/size and analytic synthetic-value checks. The TCP handshake only
// releases that child; it does not insert acceptance or change candidate state.
func crValidateOne(t *testing.T, c *Controller) {
	t.Helper()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	argv := c.cfg.ValidatorArgv
	c.cfg.ValidatorArgv = []string{argv[0], "-test.run=^TestR9HeldNativeValidatorHelper$", "--", "--r9-held-validator", listener.Addr().String()}
	defer func() { c.cfg.ValidatorArgv = argv }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	op := r9Start(func() error { return c.validateNext(ctx) })
	defer func() {
		cancel()
		if err := op.wait(t); err != nil {
			t.Error("native candidate validation failed", err)
		}
	}()
	_ = listener.SetDeadline(time.Now().Add(2 * time.Second))
	connection, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal("native validator did not start", err)
	}
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(2 * time.Second))
	var ready [1]byte
	if _, err = io.ReadFull(connection, ready[:]); err != nil {
		t.Fatal(err)
	}
	if _, err = connection.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	if err = op.wait(t); err != nil {
		t.Fatal(err)
	}
}
func crOwned(t *testing.T, c *Controller, run, unit string, want int) {
	t.Helper()
	var count int
	if err := c.db.QueryRow("SELECT count(*) FROM owners WHERE run_id=? AND unit_id=?", run, unit).Scan(&count); err != nil || count != want {
		t.Fatal("unexpected original unit ownership", unit, count, err)
	}
}
func crHeld(t *testing.T, c *Controller, ids ...string) {
	t.Helper()
	for _, id := range ids {
		owner, err := c.ManagedSession(context.Background(), id)
		if err != nil || !owner.SlotHeld || owner.ExecutionTerminal {
			t.Fatal("member/metadata evidence released an external slot", err)
		}
	}
}
func crSelected(t *testing.T, env contracts.FiniteBundleEnvelope, run string, names ...string) {
	t.Helper()
	var selected []string
	for _, member := range env.Bundle.Members {
		if member.Work.Assignment.RunID != run {
			t.Fatal("unexpected ready-pool run selected")
		}
		for _, unit := range member.Work.Assignment.Units {
			selected = append(selected, unit.UnitID)
		}
	}
	if !bytes.Equal(encoded(selected), encoded(names)) {
		t.Fatal("unsafe or missing remainder selection", selected, names)
	}
}

func TestCPUFiniteRemainderDistinctSlotLostReplyReplayAndCap(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	crSubmit(t, f.c, "remainder", "accepted-prefix", "pending-result", "interrupted-unit", "never-started")
	firstRequest := f.request
	firstRequest.MemberLimit = 1
	first, original := crBundle(t, f.c, firstRequest)
	crSelected(t, original, "remainder", "accepted-prefix", "pending-result", "interrupted-unit", "never-started")
	member := original.Bundle.Members[0]
	acceptedDigest := crPublish(t, f.c, original, member, 0)
	crValidateOne(t, f.c)
	status, err := f.c.Status(ctx, "remainder")
	if err != nil || status.Accepted != 1 {
		t.Fatal("native validator did not accept real prefix bytes", err)
	}
	pendingDigest := crPublish(t, f.c, original, member, 1)
	for _, unit := range member.Work.Assignment.Units {
		crOwned(t, f.c, "remainder", unit.UnitID, 1)
	}
	secondRequest := firstRequest
	secondRequest.RequestID, secondRequest.BundleID = "remainder-second-request", "remainder-second-bundle"
	if _, err = f.c.CreateKaggleCPUSession(ctx, crTwoSlots, secondRequest); !errors.Is(err, ErrFiniteUnavailable) {
		t.Fatal("raw/accepted evidence reassigned work before original final", err)
	}
	inventory := finiteNoStart(original, member)
	inventory.Reconciliation.ProcessStarted = true
	inventory.Reconciliation.Started = []string{"accepted-prefix", "pending-result", "interrupted-unit"}
	inventory.Reconciliation.CandidateDigests = []string{acceptedDigest, pendingDigest}
	inventory.Final.Completed = []string{"accepted-prefix", "pending-result"}
	inventory.Final.Interrupted = []string{"interrupted-unit"}
	inventory.Final.NeverStarted = []string{"never-started"}
	ack, err := f.c.ImportFiniteFinal(ctx, inventory)
	finalDigest, _ := contracts.Digest(*inventory.Final)
	if err != nil || len(ack.Members) != 1 || ack.Members[0].FinalDigest != finalDigest || ack.Members[0].ReconciliationRevision != 1 {
		t.Fatal("authentic bound partial final not acknowledged", err)
	}
	for _, unit := range member.Work.Assignment.Units {
		crOwned(t, f.c, "remainder", unit.UnitID, 0)
	}
	crHeld(t, f.c, first.ID)
	// Current-instance approval is not restored just because issued rights exist.
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err = c.CreateKaggleCPUSession(ctx, crTwoSlots, secondRequest); !errors.Is(err, ErrFiniteUnavailable) {
		t.Fatal("restart restored fresh CPU planning approval", err)
	}
	if ingressCount(t, c, "managed_sessions") != 1 {
		t.Fatal("disabled planning created a future owner")
	}
	retainedOriginal, err := c.FiniteBundle(ctx, first.BundleID)
	if err != nil || !bytes.Equal(encoded(original), encoded(retainedOriginal)) {
		t.Fatal("restart invalidated old issued rights", err)
	}
	if err = c.ConfigureKaggleCPUPlanning(ctx, f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.runtime}); err != nil {
		t.Fatal(err)
	}
	// An actual postcommit failure loses the planning response, not its owner.
	lost := errors.New("synthetic lost planning reply")
	oldHook := c.testCommitBoundary
	committed := 0
	c.testCommitBoundary = func(operation string, after bool) error {
		if oldHook != nil {
			if err := oldHook(operation, after); err != nil {
				return err
			}
		}
		if operation == "request" && after {
			committed++
			return lost
		}
		return nil
	}
	_, err = c.CreateKaggleCPUSession(ctx, crTwoSlots, secondRequest)
	c.testCommitBoundary = oldHook
	if !errors.Is(err, lost) || committed != 1 {
		t.Fatal("planning reply was not lost after real commit", err)
	}
	second, err := c.ManagedSession(ctx, secondRequest.Identity().OwnerID)
	if err != nil {
		t.Fatal("committed owner lost with reply", err)
	}
	secondBundle, err := c.FiniteBundle(ctx, second.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	crSelected(t, secondBundle, "remainder", "never-started")
	crHeld(t, c, first.ID, second.ID)
	// A pending retained result still blocks recomputation after old ownership
	// was correctly released; interruption likewise needs explicit retry policy.
	var candidateState, interruptedReason string
	if err = c.db.QueryRow("SELECT state FROM candidates WHERE digest=?", pendingDigest).Scan(&candidateState); err != nil || candidateState != "pending" {
		t.Fatal("pending result was validated or lost", err)
	}
	if err = c.db.QueryRow("SELECT reason FROM unit_attempts WHERE run_id='remainder' AND unit_id='interrupted-unit'").Scan(&interruptedReason); err != nil || interruptedReason != "interrupted: explicit retry policy required" {
		t.Fatal("interruption invented retry authority", err)
	}
	counts := map[string]int{}
	for _, table := range []string{"managed_sessions", "finite_exports", "assignments", "allocation_reservations", "members", "artifacts", "requests"} {
		counts[table] = ingressCount(t, c, table)
	}
	var retained, attempts int64
	if err = c.db.QueryRow("SELECT bytes FROM controller_retained WHERE id=1").Scan(&retained); err != nil {
		t.Fatal(err)
	}
	if err = c.db.QueryRow("SELECT sum(attempts) FROM unit_attempts").Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	replayed, replayBundle := crBundle(t, reopened, secondRequest) // No current planning approval yet.
	if !bytes.Equal(encoded(second), encoded(replayed)) || !bytes.Equal(encoded(secondBundle), encoded(replayBundle)) {
		t.Fatal("request replay changed owner, membership or absolute rights")
	}
	for table, count := range counts {
		if ingressCount(t, reopened, table) != count {
			t.Fatal("planning replay duplicated durable state", table)
		}
	}
	var afterRetained, afterAttempts int64
	if err = reopened.db.QueryRow("SELECT bytes FROM controller_retained WHERE id=1").Scan(&afterRetained); err != nil {
		t.Fatal(err)
	}
	if err = reopened.db.QueryRow("SELECT sum(attempts) FROM unit_attempts").Scan(&afterAttempts); err != nil || retained != afterRetained || attempts != afterAttempts {
		t.Fatal("planning replay recharged or repeated attempts", err)
	}
	for _, m := range replayBundle.Bundle.Members {
		a := m.Work.Assignment
		if !a.StopNewUnitsAt.Equal(secondRequest.StopNewUnitsAt) || !a.TerminateAt.Equal(secondRequest.TerminateAt) || !a.HandoffDeadline.Equal(secondRequest.HandoffDeadline) {
			t.Fatal("replay minted sliding cutoffs")
		}
		if _, err = reopened.ImportFiniteFinal(ctx, finiteNoStart(replayBundle, m)); err != nil {
			t.Fatal(err)
		}
	}
	crValidateOne(t, reopened) // Late original result, not another execution.
	status, err = reopened.Status(ctx, "remainder")
	if err != nil || status.Accepted != 2 {
		t.Fatal("late retained validation lost original result", err)
	}
	crOwned(t, reopened, "remainder", "never-started", 0)
	tx, err := reopened.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	eligible, err := reopened.resourceReady(tx, "remainder", "never-started")
	tx.Rollback()
	if err != nil || !eligible {
		t.Fatal("slot-cap negative control had no eligible remainder", err)
	}
	if err = reopened.ConfigureKaggleCPUPlanning(ctx, f.profile, "cpu-budget", []contracts.FiniteRuntimeRef{f.runtime}); err != nil {
		t.Fatal(err)
	}
	thirdRequest := firstRequest
	thirdRequest.RequestID, thirdRequest.BundleID = "remainder-third-request", "remainder-third-bundle"
	if _, err = reopened.CreateKaggleCPUSession(ctx, crTwoSlots, thirdRequest); !errors.Is(err, ErrManagedUnavailable) {
		t.Fatal("ordinary finals/acceptances recycled a held external slot", err)
	}
	crHeld(t, reopened, first.ID, second.ID)
	if ingressCount(t, reopened, "managed_sessions") != 2 || ingressCount(t, reopened, "assignments") != 2 {
		t.Fatal("slot-cap failure partially created another owner")
	}
}

func TestCPUFiniteQualifiedExecutionTerminalDoesNotAuthorizeUncertainRemainder(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	crSubmit(t, f.c, "uncertain-run", "uncertain-first", "uncertain-second")
	request := f.request
	request.MemberLimit = 1
	first, env := crBundle(t, f.c, request)
	plan := kaggle.StagePlan{Key: first.StageKey, Bundle: env, WorkersPerSession: first.WorkersPerSession}
	profile, _ := contracts.Digest(env.Bundle.KaggleCPU.Profile)
	input := kaggle.ProvisionedCPUInput{Ref: kaggle.Ref{Owner: "inputs", Slug: "qualified-private", Version: 3, Private: true}, BundleDigest: env.BundleDigest, ProfileDigest: profile, Inventory: env.Bundle.Blobs}
	binding, err := kaggle.CPUInputBinding(plan, input, first.SubmissionKey)
	if err != nil {
		t.Fatal(err)
	}
	binding.PublicationPrefix = "compact"
	source, err := kaggle.BindCPUPreparedSource(binding, "# inert local protocol fixture; never executed\n")
	if err != nil {
		t.Fatal(err)
	}
	fixture := &cmFixture{f: f, owner: first, env: env, plan: plan, input: input, source: source, files: map[string][]byte{}}
	fixture.correlate.Store(1)
	fixture.numericStatus.Store(true)
	server := httptest.NewTLSServer(http.HandlerFunc(fixture.serve))
	defer server.Close()
	fixture.server = server
	for i := 0; i < 2; i++ {
		if _, err = cmAdvance(t, f.c, fixture, fixture.setup, f.c.CollectManagedOutputs); err != nil {
			t.Fatal(err)
		}
	}
	member := env.Bundle.Members[0]
	unknown := finiteNoStart(env, member)
	unknown.Final = nil
	unknown.Uncertain = true
	unknown.Reconciliation.ProcessStarted = true
	unknown.Reconciliation.Quiescent = false
	unknown.Reconciliation.Started = []string{"uncertain-first", "uncertain-second"}
	if _, err = f.c.ImportFiniteFinal(ctx, unknown); err != nil {
		t.Fatal(err)
	}
	// The actual observe/collect paths must not promote an unqualified numeric
	// status or empty output listing into execution or member terminal proof.
	beforeObservation := fixture.gets.Load()
	for i := 0; i < 2; i++ {
		if _, err = cmAdvance(t, f.c, fixture, fixture.setup, f.c.CollectManagedOutputs); err != nil {
			t.Fatal(err)
		}
	}
	current, err := f.c.ManagedSession(ctx, first.ID)
	if err != nil || current.Phase != ManagedRunning || current.CollectionComplete || current.ExecutionTerminal || !current.SlotHeld || fixture.gets.Load() != beforeObservation {
		t.Fatal("unqualified status/EOF manufactured execution or collection proof", err)
	}
	// Literal COMPLETE still cannot settle execution when fresh exact-version
	// correlation fails. This is not a blanket ban on the new qualified policy.
	fixture.numericStatus.Store(false)
	fixture.correlate.Store(0)
	current, err = cmAdvance(t, f.c, fixture, fixture.setup, f.c.CollectManagedOutputs)
	var throttled *kaggle.CPUHTTPError
	if !errors.As(err, &throttled) || throttled.Status != 429 || current.ExecutionTerminal || !current.SlotHeld || fixture.gets.Load() != beforeObservation+1 {
		t.Fatal("raw COMPLETE without successful fresh correlation released capacity", err)
	}
	if _, err = cmAdvance(t, f.c, fixture, fixture.setup, f.c.CollectManagedOutputs); err != nil {
		t.Fatal("unqualified empty collection changed ordinary ownership", err)
	}
	fixture.correlate.Store(1)
	current, err = cmAdvance(t, f.c, fixture, fixture.setup, f.c.CollectManagedOutputs)
	if err != nil || current.Phase != ManagedCollecting || current.CollectionComplete || !current.ExecutionTerminal || current.SlotHeld || fixture.gets.Load() != beforeObservation+2 {
		t.Fatal("exact COMPLETE plus fresh original-source/input/version correlation did not settle only execution capacity", err)
	}
	unsupported := unknown
	unsupported.Uncertain = false
	unsupported.Reconciliation.Revision++
	unsupported.Reconciliation.RequestID = "unsupported-quiescence-after-unknown"
	unsupported.Reconciliation.Quiescent = true
	unsupported.Final = &contracts.FinalReport{Receipt: finiteReceipt(*member.Work.Assignment, "unsupported-interrupted-final"), Interrupted: []string{"uncertain-first", "uncertain-second"}}
	if _, err = f.c.ImportFiniteFinal(ctx, unsupported); err == nil {
		t.Fatal("sticky uncertainty accepted unqualified terminal/retry proof")
	}
	for _, unit := range member.Work.Assignment.Units {
		crOwned(t, f.c, "uncertain-run", unit.UnitID, 1)
	}
	uncertainStatus, err := f.c.Status(ctx, "uncertain-run")
	if err != nil || uncertainStatus.UncertainAssignments != 1 {
		t.Fatal("raw provider completion erased sticky execution uncertainty", err)
	}
	secondRequest := request
	secondRequest.RequestID, secondRequest.BundleID = "uncertain-second-request", "uncertain-second-bundle"
	if _, err = f.c.CreateKaggleCPUSession(ctx, crTwoSlots, secondRequest); !errors.Is(err, ErrFiniteUnavailable) {
		t.Fatal("unknown owned units became remainder", err)
	}
	// The existing selector is a GLOBAL ready pool, not a run-scoped request.
	// Uncertainty in one owner must not freeze a distinct eligible package.
	crSubmit(t, f.c, "unrelated-run", "unrelated-ready")
	second, err := f.c.CreateKaggleCPUSession(ctx, ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, secondRequest)
	if err != nil {
		t.Fatal("qualified release did not permit an independent owner within one approved slot", err)
	}
	secondBundle, err := f.c.FiniteBundle(ctx, second.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	crSelected(t, secondBundle, "unrelated-run", "unrelated-ready")
	crHeld(t, f.c, second.ID)
	original, err := f.c.ManagedSession(ctx, first.ID)
	if err != nil || !original.ExecutionTerminal || original.SlotHeld || original.CollectionComplete {
		t.Fatal("new independent admission changed original execution/collection evidence", err)
	}
	for _, unit := range member.Work.Assignment.Units {
		crOwned(t, f.c, "uncertain-run", unit.UnitID, 1)
	}
	if ingressCount(t, f.c, "acceptances") != 0 || fixture.saves.Load() != 1 {
		t.Fatal("metadata observation fabricated science or repeated submission")
	}
}
