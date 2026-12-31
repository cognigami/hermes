package controller

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/testdata/synthetic"
)

const (
	r9AcceptedUnits   = 128
	r9PayloadBytes    = 16 << 20
	r9BlockedPackages = 256
)

type r9Fixture struct {
	c     *Controller
	cfg   Config
	wire  workflowWireFixture
	opens atomic.Int64
}

func r9New(t *testing.T, constructors HTTPConstructors, validator []string) *r9Fixture {
	t.Helper()
	// Reuse the existing native build fixture once, but give this workload its
	// own explicit byte allowances and observer before the authority is opened.
	base := setup(t, constructors)
	base.stop()
	p := fixtureResourcePolicy([]string{"worker"})
	p.Hosts[0].Limits.SpoolBytes = 256 << 20
	p.TransferReservation.SpoolBytes = r9PayloadBytes
	p.Profiles[0].Allocation.Resources.SpoolBytes = 48 << 20
	f := &r9Fixture{cfg: base.cfg}
	f.cfg.Root = filepath.Join(t.TempDir(), "r9-controller")
	f.cfg.Workers = []string{"worker"}
	f.cfg.ResourcePolicy = p
	f.cfg.MaxArtifactBytes = r9PayloadBytes
	if validator != nil {
		f.cfg.ValidatorArgv = validator
	}
	f.cfg.testArtifactOpen = func(string) { f.opens.Add(1) }
	var err error
	f.c, err = Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.c.Close(); err != nil {
			t.Error(err)
		}
	})
	seedFixtureInventory(t, f.c)
	f.wire = workflowWire(t, constructors, f.c, nil)
	return f
}

func r9Submission(run string, units int, preparation []contracts.Artifact) contracts.Submission {
	s := contracts.Submission{SchemaVersion: 1, RequestID: run + "-submit", RunID: run}
	p := contracts.Package{SchemaVersion: 1, PackageID: run + "-package", Preparation: preparation}
	for i := 0; i < units; i++ {
		id := fmt.Sprintf("%s-unit-%03d", run, i)
		u := contracts.Unit{SchemaVersion: 1, UnitID: id, SpecDigest: contracts.Hash([]byte(id)), Operation: "synthetic-v1", Runtime: "synthetic-v1", Validator: "synthetic-v1"}
		s.Units = append(s.Units, u)
		p.Units = append(p.Units, contracts.UnitRef{UnitID: id, SpecDigest: u.SpecDigest})
	}
	s.Packages = []contracts.Package{p}
	return s
}

type r9Corpus struct {
	submission contracts.Submission
	report     contracts.CandidateReport
	final      contracts.FinalReport
}

func r9Queue(t *testing.T, f *r9Fixture, ctx context.Context, s contracts.Submission) r9Corpus {
	t.Helper()
	if err := f.wire.operator.Do(ctx, "POST", "/v1/runs", s, nil); err != nil {
		t.Fatal(err)
	}
	corpus := r9Corpus{submission: s}
	seen := map[string]bool{}
	expected := map[string]contracts.Unit{}
	for _, unit := range s.Units {
		expected[unit.UnitID] = unit
	}
	for batch := 0; len(seen) < len(s.Units); batch++ {
		// Existing reservation admits at most 64 units per assignment. Finish
		// each actual grant before polling the remaining package members.
		var work contracts.Work
		poll := contracts.PollRequest{SchemaVersion: 1, RequestID: fmt.Sprintf("%s-poll-%d", s.RunID, batch), WorkerID: "worker", SessionID: "r9-session"}
		if err := f.wire.worker.Do(ctx, "POST", "/v1/poll", poll, &work); err != nil {
			t.Fatal(err)
		}
		if work.Assignment == nil || work.Assignment.RunID != s.RunID || len(work.Units) == 0 {
			t.Fatal("R9 fixture did not reserve its remaining package members", work)
		}
		receipt := contracts.Receipt{SchemaVersion: 1, RequestID: fmt.Sprintf("%s-receipt-%d", s.RunID, batch), AssignmentID: work.Assignment.AssignmentID, WorkerID: poll.WorkerID, SessionID: poll.SessionID}
		if err := f.wire.worker.Do(ctx, "POST", "/v1/receipt", receipt, nil); err != nil {
			t.Fatal(err)
		}
		var completed []string
		for _, unit := range work.Units {
			definition, known := expected[unit.UnitID]
			if !known || contracts.CompatibleUnit(definition, unit) != nil {
				t.Fatal("R9 reservation changed unit meaning", unit.UnitID)
			}
			if seen[unit.UnitID] {
				t.Fatal("R9 fixture received a duplicate unit", unit.UnitID)
			}
			seen[unit.UnitID] = true
			candidate, data := singleCandidate(*work.Assignment, unit)
			ref := candidate.Files[0].Artifact
			if err := f.wire.worker.Publish(ctx, ref.Digest, ref.Size, candidate.AssignmentID, bytes.NewReader(data)); err != nil {
				t.Fatal(err)
			}
			receipt.RequestID = s.RunID + "-candidate-" + unit.UnitID
			report := contracts.CandidateReport{Receipt: receipt, Candidate: candidate}
			if err := f.wire.worker.Do(ctx, "POST", "/v1/candidate", report, nil); err != nil {
				t.Fatal(err)
			}
			corpus.report = report
			completed = append(completed, unit.UnitID)
		}
		receipt.RequestID = fmt.Sprintf("%s-final-%d", s.RunID, batch)
		corpus.final = contracts.FinalReport{Receipt: receipt, Completed: completed}
		if err := f.wire.worker.Do(ctx, "POST", "/v1/final", corpus.final, nil); err != nil {
			t.Fatal(err)
		}
	}
	return corpus
}

type r9CountingReader struct {
	source io.Reader
	bytes  int64
}

func (r *r9CountingReader) Read(p []byte) (int, error) {
	n, err := r.source.Read(p)
	r.bytes += int64(n)
	return n, err
}

func r9Attempts(t *testing.T, c *Controller, run string) int {
	t.Helper()
	var attempts int
	if err := c.db.QueryRow(`SELECT coalesce(sum(attempts),0) FROM candidates WHERE run_id=?`, run).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	return attempts
}

func r9Metadata(t *testing.T, f *r9Fixture, ctx context.Context, corpus r9Corpus, phase string) {
	t.Helper()
	for i := 0; i < 8; i++ {
		var status contracts.Status
		if err := f.wire.operator.Do(ctx, "GET", "/v1/status?run="+corpus.submission.RunID, nil, &status); err != nil {
			t.Fatal(err)
		}
		if status.Accepted != r9AcceptedUnits || status.Units != r9AcceptedUnits || !status.Quiescent || status.ValidationFailures != 0 || status.Conflicts != 0 {
			t.Fatal("metadata lookup changed accepted history", status)
		}
		// Actual completion/raw-publication replay, not just a SELECT over the
		// acceptance table. These already-committed requests need no payload.
		if err := f.wire.worker.Do(ctx, "POST", "/v1/candidate", corpus.report, nil); err != nil {
			t.Fatal(err)
		}
		if err := f.wire.worker.Do(ctx, "POST", "/v1/final", corpus.final, nil); err != nil {
			t.Fatal(err)
		}
		if err := f.c.validateNext(ctx); err != nil {
			t.Fatal(err)
		}
		var empty contracts.Work
		if err := f.wire.worker.Do(ctx, "POST", "/v1/poll", contracts.PollRequest{SchemaVersion: 1, RequestID: fmt.Sprintf("r9-%s-empty-%d", phase, i), WorkerID: "worker", SessionID: "r9-session"}, &empty); err != nil || empty.Assignment != nil {
			t.Fatal("accepted package became executable again", empty, err)
		}
	}
}

func ScenarioControllerRepresentativeMetadataHasNoPayloadOpens(t *testing.T, constructors HTTPConstructors) {
	f := r9New(t, constructors, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("R9-data-"), r9PayloadBytes/8)
	ref := contracts.Artifact{Digest: contracts.Hash(payload), Size: int64(len(payload)), MediaType: "application/octet-stream"}
	reader := &r9CountingReader{source: bytes.NewReader(payload)}
	// A successful normal publication verifies length/hash and durable ingress;
	// count this real source consumption, not merely the declared descriptor.
	if err := f.c.PublishArtifact(ctx, ref.Digest, ref.Size, "", reader); err != nil || reader.bytes != r9PayloadBytes {
		t.Fatal("representative boundary verification did not consume exactly 16 MiB", reader.bytes, err)
	}
	corpus := r9Queue(t, f, ctx, r9Submission("r9-corpus", r9AcceptedUnits, []contracts.Artifact{ref}))
	for i := 0; i < r9AcceptedUnits; i++ {
		if err := f.c.validateNext(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if attempts := r9Attempts(t, f.c, corpus.submission.RunID); attempts != r9AcceptedUnits {
		t.Fatal("corpus did not execute one genuine native validation per unit", attempts)
	}
	// Prove the observation seam works before measuring zero. It runs even for
	// invalid attempted opens; successful ordinary Open exposes the actual blob.
	before := f.opens.Load()
	file, err := f.c.store.Open(ref.Digest)
	if err != nil {
		t.Fatal(err)
	}
	var sample [1]byte
	_, readErr := file.Read(sample[:])
	if err = errors.Join(readErr, file.Close()); err != nil || f.opens.Load() != before+1 {
		t.Fatal("positive payload-open control was not observed", err, before, f.opens.Load())
	}
	before = f.opens.Load()
	if _, err = f.c.store.Open("invalid-r9-digest"); err == nil || f.opens.Load() != before+1 {
		t.Fatal("failed open attempt was not observed", err, before, f.opens.Load())
	}
	f.opens.Store(0)
	r9Metadata(t, f, ctx, corpus, "before-reopen")
	f.wire.server.Close()
	f.wire.operator.HTTP.CloseIdleConnections()
	f.wire.worker.HTTP.CloseIdleConnections()
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(f.cfg) // Observer installed before DB initialization/recovery.
	if err != nil {
		t.Fatal(err)
	}
	f.c = reopened
	f.wire = workflowWire(t, constructors, f.c, nil)
	r9Metadata(t, f, ctx, corpus, "after-reopen")
	if f.opens.Load() != 0 || r9Attempts(t, f.c, corpus.submission.RunID) != r9AcceptedUnits {
		t.Fatal("status/completion/recovery opened retained payloads or repeated validation", f.opens.Load())
	}
	t.Logf("accepted_units=%d shared_preparation_bytes=%d small_outputs=%d measured_payload_open_attempts=%d; constructor directory/scratch enumeration is not a payload-open measurement", r9AcceptedUnits, ref.Size, r9AcceptedUnits, f.opens.Load())
}

// The actual controller child blocks outside SQL at an owned loopback TCP
// handshake. No commit-boundary hook, shell, child wrapper or production gate.
func TestR9HeldNativeValidatorHelper(t *testing.T) {
	marker := -1
	for i, arg := range os.Args {
		if arg == "--r9-held-validator" {
			marker = i
			break
		}
	}
	if marker < 0 {
		return
	}
	if marker+1 >= len(os.Args) {
		os.Exit(2)
	}
	connection, err := net.DialTimeout("tcp", os.Args[marker+1], 2*time.Second)
	if err != nil {
		os.Exit(2)
	}
	_ = connection.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err = connection.Write([]byte{1}); err != nil {
		os.Exit(2)
	}
	var release [1]byte
	if _, err = io.ReadFull(connection, release[:]); err != nil {
		os.Exit(2)
	}
	_ = connection.Close()
	flags := flag.NewFlagSet("r9-validator", flag.ContinueOnError)
	manifest := flags.String("manifest", "", "candidate")
	root := flags.String("root", "", "results")
	unit := flags.String("unit", "", "unit")
	if flags.Parse(os.Args[marker+2:]) != nil {
		os.Exit(2)
	}
	var candidate contracts.Candidate
	var definition contracts.Unit
	if synthetic.Load(*manifest, &candidate) != nil || candidate.Validate() != nil || synthetic.Load(*unit, &definition) != nil || definition.Validate() != nil {
		os.Exit(2)
	}
	valid := candidate.UnitID == definition.UnitID && candidate.SpecDigest == definition.SpecDigest && candidate.Outcome == "complete" && len(candidate.Files) == 1
	for _, file := range candidate.Files {
		body, err := synthetic.ReadFile(*root, file.Path)
		if err != nil || contracts.Hash(body) != file.Artifact.Digest || int64(len(body)) != file.Artifact.Size {
			os.Exit(2)
		}
		var result synthetic.Result
		if contracts.Decode(bytes.NewReader(body), &result) != nil {
			os.Exit(2)
		}
		valid = valid && result.UnitID == definition.UnitID && result.SpecDigest == definition.SpecDigest && result.Value == synthetic.Expected(definition.UnitID, definition.SpecDigest)
	}
	body := encoded(contracts.Verdict{SchemaVersion: 1, Valid: valid, Reason: "R9 supplied synthetic result"})
	if _, err = os.Stdout.Write(body); err != nil {
		os.Exit(2)
	}
	os.Exit(0) // Do not append the Go test harness PASS line to the verdict.
}

type r9Operation struct {
	done    chan struct{}
	err     error
	elapsed time.Duration
}

func r9Start(work func() error) *r9Operation {
	op := &r9Operation{done: make(chan struct{})}
	go func() { began := time.Now(); op.err = work(); op.elapsed = time.Since(began); close(op.done) }()
	return op
}
func (op *r9Operation) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-op.done:
		return op.err
	case <-time.After(2 * time.Second):
		t.Error("owned R9 operation exceeded existing ingress test bound")
		// Callers provide canceled/bounded contexts and release IO barriers
		// before cleanup. Never close root authority over an unjoined worker.
		<-op.done
		return errors.Join(context.DeadlineExceeded, op.err)
	}
}

func ScenarioControllerMetadataResponsiveDuringTransferValidationAndScan(t *testing.T, constructors HTTPConstructors) {
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	f := r9New(t, constructors, []string{executable, "-test.run=^TestR9HeldNativeValidatorHelper$", "--", "--r9-held-validator", listener.Addr().String()})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	corpus := r9Queue(t, f, ctx, r9Submission("r9-held", 1, nil))
	// Prepare scan work before starting the child's original five-second IO
	// deadline; submission time is not part of the responsiveness measurement.
	hard := r9Submission("r9-hard", r9BlockedPackages, nil)
	hard.Packages = nil
	for i := range hard.Units {
		u := &hard.Units[i]
		u.RequiredCapabilities = []string{"hard_tree_memory"}
		hard.Packages = append(hard.Packages, contracts.Package{SchemaVersion: 1, PackageID: u.UnitID, Units: []contracts.UnitRef{{UnitID: u.UnitID, SpecDigest: u.SpecDigest}}})
	}
	if err = f.wire.operator.Do(ctx, "POST", "/v1/runs", hard, nil); err != nil {
		t.Fatal(err)
	}
	tail := r9Submission("r9-eligible-tail", 1, nil)
	if err = f.wire.operator.Do(ctx, "POST", "/v1/runs", tail, nil); err != nil {
		t.Fatal(err)
	}
	validationCtx, stopValidation := context.WithCancel(ctx)
	validation := r9Start(func() error { return f.c.validateNext(validationCtx) })
	t.Cleanup(func() { stopValidation(); _ = validation.wait(t) })
	_ = listener.SetDeadline(time.Now().Add(2 * time.Second))
	connection, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	_ = connection.SetReadDeadline(time.Now().Add(2 * time.Second))
	var started [1]byte
	if _, err = io.ReadFull(connection, started[:]); err != nil {
		t.Fatal(err)
	}
	_ = connection.SetReadDeadline(time.Time{})

	data := []byte("admitted R9 transfer remains outside metadata transaction")
	blocked := &ingressClosable{ingressBlocking: &ingressBlocking{started: make(chan struct{}), unblock: make(chan struct{}), body: bytes.NewReader(data)}}
	transferCtx, stopTransfer := context.WithCancel(ctx)
	transfer := r9Start(func() error {
		return f.c.PublishArtifact(transferCtx, contracts.Hash(data), int64(len(data)), "", blocked)
	})
	t.Cleanup(func() { stopTransfer(); blocked.Close(); _ = transfer.wait(t) })
	ingressWait(t, blocked.started)

	// Each public poll examines one bounded ready-package page (currently one
	// package). The eligible tail must be reached after all 256 blocked heads.
	poll := func(bound context.Context, index int) error {
		var work contracts.Work
		request := contracts.PollRequest{SchemaVersion: 1, RequestID: fmt.Sprintf("r9-scan-%03d", index), WorkerID: "worker", SessionID: "r9-session"}
		if err := f.wire.worker.Do(bound, "POST", "/v1/poll", request, &work); err != nil {
			return err
		}
		if index < r9BlockedPackages && work.Assignment != nil {
			return errors.New("ineligible prefix was dispatched")
		}
		if index == r9BlockedPackages && (work.Assignment == nil || work.Assignment.RunID != tail.RunID) {
			return errors.New("bounded ready scan failed to reach eligible tail")
		}
		return nil
	}
	requests, endRequests := context.WithTimeout(ctx, 2*time.Second)
	defer endRequests()
	if err = poll(requests, 0); err != nil {
		t.Fatal(err)
	} // Scan progress before control is submitted.
	gate := make(chan struct{})
	scan := r9Start(func() error {
		<-gate
		for i := 1; i <= r9BlockedPackages; i++ {
			if err := poll(requests, i); err != nil {
				return err
			}
		}
		return nil
	})
	status := r9Start(func() error {
		<-gate
		var current contracts.Status
		if err := f.wire.operator.Do(requests, "GET", "/v1/status?run="+corpus.submission.RunID, nil, &current); err != nil {
			return err
		}
		if current.Units != 1 || current.Accepted != 0 || current.ValidationFailures != 0 {
			return errors.New("status changed while native validator held")
		}
		return nil
	})
	control := r9Start(func() error {
		<-gate
		var result contracts.ControlStatus
		request := contracts.ControlRequest{SchemaVersion: 1, RequestID: "r9-drain-held-run", TargetKind: "run", TargetID: corpus.submission.RunID, Action: "drain", TerminateAt: time.Now().Add(time.Minute)}
		if err := f.wire.operator.Do(requests, "POST", "/v1/control", request, &result); err != nil {
			return err
		}
		if err := f.wire.operator.Do(requests, "GET", "/v1/control/status?kind=run&target="+corpus.submission.RunID, nil, &result); err != nil {
			return err
		}
		if result.Revision != 1 || !result.IssuancePaused {
			return errors.New("drain intent/status not visible")
		}
		return nil
	})
	report := r9Start(func() error { <-gate; return f.wire.worker.Do(requests, "POST", "/v1/candidate", corpus.report, nil) })
	close(gate)
	// Join every request even if one fails, before fixture/root cleanup.
	for name, operation := range map[string]*r9Operation{"scan": scan, "status": status, "control": control, "report": report} {
		if err := operation.wait(t); err != nil {
			t.Errorf("R9 %s response: %v", name, err)
		}
		t.Logf("%s duration=%s (includes launch gate; shared existing 2s deadline)", name, operation.elapsed)
	}
	select {
	case <-validation.done:
		t.Fatal("validator ceased being held before responses", validation.err)
	default:
	}
	select {
	case <-transfer.done:
		t.Fatal("transfer ceased being held before responses", transfer.err)
	default:
	}
	_ = connection.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err = connection.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	blocked.Close()
	if err = transfer.wait(t); err != nil {
		t.Fatal(err)
	}
	if err = validation.wait(t); err != nil {
		t.Fatal(err)
	}
	var accepted contracts.Status
	if err = f.wire.operator.Do(ctx, "GET", "/v1/status?run="+corpus.submission.RunID, nil, &accepted); err != nil || accepted.Accepted != 1 {
		t.Fatal("released native validator did not accept real synthetic result", accepted, err)
	}
	t.Logf("blocked_ready_packages=%d eligible_tail_reached=true; transfer/native-validator IO held outside SQL; legitimate payload opens in this phase are not zero-open failures", r9BlockedPackages)
}
