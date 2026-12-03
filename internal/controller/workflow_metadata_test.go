package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
)

// The approved test executable is a real leaf process. It receives only the
// ordinary stdin/staged-file protocol, not the controller or its artifact root.
func TestWorkflowMetadataProtocolProcess(t *testing.T) {
	if len(os.Args) < 2 || os.Args[len(os.Args)-2] != "--workflow-metadata-child" {
		return
	}
	if err := workflowMetadataProcess(os.Args[len(os.Args)-1]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}

func workflowMetadataProcess(mode string) error {
	data, err := io.ReadAll(os.Stdin)
	if err != nil {
		return err
	}
	var input contracts.WorkflowAdapterInput
	if err = contracts.Decode(bytes.NewReader(data), &input); err != nil {
		return err
	}
	if err = input.Validate(); err != nil {
		return err
	}
	files := map[string]contracts.Artifact{input.SettingsFile: input.Settings}
	if input.DecisionFile != "" {
		files[input.DecisionFile] = input.Decision
	} else {
		var fields map[string]json.RawMessage
		if err = json.Unmarshal(data, &fields); err != nil {
			return err
		}
		for _, name := range []string{"decision", "decision_file", "candidate_digest"} {
			if _, ok := fields[name]; ok {
				return fmt.Errorf("absent decision field %q was serialized", name)
			}
		}
	}
	if input.AcceptedResults != nil {
		files[input.AcceptedResultsFile] = *input.AcceptedResults
	}
	if input.ApplicationState != nil {
		files[input.ApplicationStateFile] = *input.ApplicationState
	}
	entries, err := os.ReadDir(".")
	if err != nil || len(entries) != len(files) {
		return fmt.Errorf("staged file count: %d/%d: %v", len(entries), len(files), err)
	}
	for name, ref := range files {
		b, err := os.ReadFile(name)
		if err != nil {
			return err
		}
		if int64(len(b)) != ref.Size || contracts.Hash(b) != ref.Digest {
			return fmt.Errorf("staged bytes differ for %s", name)
		}
	}
	settings, err := os.ReadFile(input.SettingsFile)
	if err != nil {
		return err
	}
	if mode == "echo" {
		_, err = os.Stdout.Write(settings)
		return err
	}
	if input.AcceptedResults == nil || input.ApplicationState == nil || input.DecisionFile != "" {
		return errors.New("derive requires reference metadata without a designated decision")
	}
	var out contracts.WorkflowAdapterOutput
	if err = json.Unmarshal(settings, &out); err != nil {
		return err
	}
	manifest, err := os.ReadFile(input.AcceptedResultsFile)
	if err != nil {
		return err
	}
	// Derive two fresh, small application specs from the supplied canonical
	// manifest identity. No accepted result payload is opened recursively.
	for i := range 2 {
		b := []byte(fmt.Sprintf(`{"accepted_results_digest":%q,"index":%d}`, contracts.Hash(manifest), i))
		ref := contracts.Artifact{Digest: contracts.Hash(b), Size: int64(len(b)), MediaType: "application/json"}
		out.Next.MetadataArtifacts = append(out.Next.MetadataArtifacts, contracts.WorkflowMetadataArtifact{Artifact: ref, Data: b})
		if i == 0 {
			out.Next.Submission.Units[0].Inputs = append(out.Next.Submission.Units[0].Inputs, ref)
			out.Next.Submission.Units[0].SpecDigest = ref.Digest
			out.Next.Submission.Packages[0].Units[0].SpecDigest = ref.Digest
		} else {
			out.Next.Submission.Packages[0].Preparation = append(out.Next.Submission.Packages[0].Preparation, ref)
		}
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}

func newWorkflowMetadataFixture(t *testing.T, mode string, output []byte, reference bool) *workflowFixture {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	binary, err := os.ReadFile(executable)
	if err != nil {
		t.Fatal(err)
	}
	policy := fixtureResourcePolicy([]string{"worker"})
	// The test executable includes all controller tests and is larger than the
	// tiny example adapter. These are explicit local synthetic ceilings.
	policy.Hosts[0].Limits.SpoolBytes = 512 << 20
	f := &workflowFixture{cfg: Config{ResourcePolicy: policy, Root: filepath.Join(t.TempDir(), "controller"), Workers: []string{"worker"}, Profile: "synthetic-local", Runtime: "synthetic-v1", Validator: "synthetic-v1", ValidatorArgv: []string{"/usr/bin/true"}, MaxArtifactBytes: 2 << 20}}
	f.c, err = Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.c.Close() })
	if err = f.c.InstallWorkflows(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.adapter = WorkflowAdapterConfig{Contract: "metadata-v1", RuntimeDigest: contracts.Hash(binary), Argv: []string{executable, "-test.run=^TestWorkflowMetadataProtocolProcess$", "--", "--workflow-metadata-child", mode}, Timeout: 5 * time.Second, MaxMetadataBytes: contracts.MaxMetadataBytes, MaxLogBytes: contracts.MaxMessageBytes}
	f.approved, err = f.c.approveWorkflowAdapter(context.Background(), f.adapter)
	if err != nil {
		t.Fatal(err)
	}
	state := workflowArtifact(t, f.c, []byte(`{"catalogue":[],"unloaded_digest":"`+contracts.Hash([]byte("not published"))+`"}`))
	initial := workflowGraph("first")
	f.next = contracts.WorkflowNext{Submission: workflowGraph("second")}
	if reference {
		f.next.ApplicationState = &state
	} else {
		f.next.DecisionUnit = "second-unit"
		f.next.DecisionPath = "decision.json"
	}
	if output == nil {
		output = encoded(contracts.WorkflowAdapterOutput{SchemaVersion: 1, Next: &f.next})
	}
	settings := workflowArtifact(t, f.c, output)
	f.registration = contracts.WorkflowRegistration{SchemaVersion: 1, RequestID: "register", WorkflowID: "workflow", Contract: f.adapter.Contract, RuntimeDigest: f.adapter.RuntimeDigest, Settings: settings, Initial: initial}
	if reference {
		f.registration.ApplicationState = &state
	} else {
		f.registration.DecisionUnit = "first-unit"
		f.registration.DecisionPath = "decision.json"
	}
	if _, err = f.c.RegisterWorkflow(context.Background(), f.registration, f.adapter); err != nil {
		t.Fatal(err)
	}
	f.decision = workflowArtifact(t, f.c, []byte(`{"continue":true}`))
	workflowAccept(t, f, "first", f.decision)
	return f
}

func TestWorkflowMetadataAdapterStagesOnlyNamedReferences(t *testing.T) {
	for _, designation := range []bool{false, true} {
		t.Run(fmt.Sprint(designation), func(t *testing.T) {
			f := newWorkflowMetadataFixture(t, "echo", encoded(contracts.WorkflowAdapterOutput{SchemaVersion: 1, StopReason: "done"}), true)
			x := workflowLoad(t, f.c)
			if err := f.c.publishWorkflowInput(context.Background(), x); err != nil {
				t.Fatal(err)
			}
			if designation {
				x.input.CandidateDigest = contracts.Hash([]byte("candidate"))
				x.input.Decision = f.decision
				x.input.DecisionFile = "decision.json"
			}
			out, err := f.c.invokeWorkflowAdapter(context.Background(), f.approved, x.input)
			if err != nil || out.StopReason != "done" {
				t.Fatalf("real protocol staging: %+v %v", out, err)
			}
			if got := workflowCount(t, f.c, `SELECT count(*) FROM validator_claims WHERE started=1 AND exited=1`); got != 1 {
				t.Fatalf("joined child count %d", got)
			}
			if got := workflowCount(t, f.c, `SELECT count(*) FROM controller_storage WHERE claim_id IS NOT NULL`); got != 0 {
				t.Fatalf("staging scratch retained: %d", got)
			}
		})
	}
}

func TestWorkflowMetadataAdapterBoundsAndPathPairs(t *testing.T) {
	f := newWorkflowMetadataFixture(t, "echo", encoded(contracts.WorkflowAdapterOutput{SchemaVersion: 1, StopReason: "done"}), true)
	input := workflowLoad(t, f.c).input
	for _, name := range []string{"manifest-too-large", "state-too-large", "missing-state-path", "missing-manifest-ref", "duplicate-path", "decision-without-candidate"} {
		t.Run(name, func(t *testing.T) {
			x := input
			a := f.approved
			a.cfg.MaxMetadataBytes = 4096
			switch name {
			case "manifest-too-large":
				ref := *x.AcceptedResults
				ref.Size = 4097
				x.AcceptedResults = &ref
			case "state-too-large":
				ref := *x.ApplicationState
				ref.Size = contracts.MaxMetadataBytes + 1
				x.ApplicationState = &ref
			case "missing-state-path":
				x.ApplicationStateFile = ""
			case "missing-manifest-ref":
				x.AcceptedResults = nil
			case "duplicate-path":
				x.ApplicationStateFile = x.AcceptedResultsFile
			case "decision-without-candidate":
				x.Decision = f.decision
				x.DecisionFile = "decision.json"
			}
			if _, err := f.c.invokeWorkflowAdapter(context.Background(), a, x); err == nil {
				t.Fatal("invalid staging input accepted")
			}
			if got := workflowCount(t, f.c, `SELECT count(*) FROM validator_claims`); got != 0 {
				t.Fatalf("invalid input acquired child claim: %d", got)
			}
		})
	}
	// All three actual paths consume scratch, even when they share one digest.
	same := workflowArtifact(t, f.c, []byte(strings.Repeat("x", 1024)))
	input.Settings, input.AcceptedResults, input.ApplicationState = same, &same, &same
	p := copyFixturePolicy(t, f.cfg.ResourcePolicy)
	p.Revision++
	p.ValidatorReservation.SpoolBytes = 3*same.Size - 1
	ingressPolicyChange(t, f.c, p)
	if _, err := f.c.invokeWorkflowAdapter(context.Background(), f.approved, input); !errors.Is(err, ErrControllerCapacity) {
		t.Fatalf("per-path staging reservation: %v", err)
	}
	if got := workflowCount(t, f.c, `SELECT count(*) FROM validator_claims`); got != 0 {
		t.Fatalf("unadmitted child: %d", got)
	}
}

func TestWorkflowMetadataApprovalBoundPrecedesManifestPublication(t *testing.T) {
	f := newWorkflowMetadataFixture(t, "echo", encoded(contracts.WorkflowAdapterOutput{SchemaVersion: 1, StopReason: "done"}), true)
	x := workflowLoad(t, f.c)
	ref := *x.input.AcceptedResults
	if ref.Size > contracts.MaxMetadataBytes || ref.Size < 2 {
		t.Fatal("invalid bounded manifest fixture", ref.Size)
	}
	a := f.approved
	a.cfg.MaxMetadataBytes = int(ref.Size) - 1
	if err := f.c.advanceWorkflow(context.Background(), a, "workflow"); err == nil {
		t.Fatal("manifest larger than approval was admitted")
	}
	var registered int
	if err := f.c.db.QueryRow(`SELECT count(*) FROM artifacts WHERE digest=?`, ref.Digest).Scan(&registered); err != nil || registered != 0 {
		t.Fatal("unapproved manifest entered catalog", registered, err)
	}
	reader, err := f.c.store.Open(ref.Digest)
	if reader != nil {
		reader.Close()
	}
	if !os.IsNotExist(err) {
		t.Fatal("unapproved manifest entered CAS", err)
	}
	if n := workflowCount(t, f.c, `SELECT count(*) FROM validator_claims`); n != 0 {
		t.Fatal("unapproved manifest acquired child", n)
	}
	if n := workflowCount(t, f.c, `SELECT count(*) FROM workflow_intents`); n != 0 {
		t.Fatal("unapproved manifest created intent", n)
	}
}

func TestWorkflowMetadataAdapterRejectsMalformedInlineAndWholeOutputBounds(t *testing.T) {
	f := newWorkflowMetadataFixture(t, "echo", nil, true)
	x := workflowLoad(t, f.c)
	if err := f.c.publishWorkflowInput(context.Background(), x); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"malformed", "invalid-base64", "wrong-digest", "wrong-size", "duplicate", "unreferenced", "approval-base64-bound", "normal-base64-bound", "canonical-expansion"} {
		t.Run(mode, func(t *testing.T) {
			data := []byte(`{"spec":1}`)
			limit := contracts.MaxMetadataBytes
			if mode == "approval-base64-bound" {
				limit = 4096
				data = bytes.Repeat([]byte("x"), 3*limit/4)
			} else if mode == "normal-base64-bound" {
				data = bytes.Repeat([]byte("x"), 3*limit/4)
			}
			ref := contracts.Artifact{Digest: contracts.Hash(data), Size: int64(len(data)), MediaType: "application/json"}
			next := contracts.WorkflowNext{Submission: workflowGraph("second"), ApplicationState: f.registration.ApplicationState, MetadataArtifacts: []contracts.WorkflowMetadataArtifact{{Artifact: ref, Data: data}}}
			next.Submission.Units[0].Inputs = []contracts.Artifact{ref}
			switch mode {
			case "wrong-digest":
				next.MetadataArtifacts[0].Data = []byte(`{"spec":2}`)
			case "wrong-size":
				next.MetadataArtifacts[0].Data = append(next.MetadataArtifacts[0].Data, ' ')
			case "duplicate":
				next.MetadataArtifacts = append(next.MetadataArtifacts, next.MetadataArtifacts[0])
			case "unreferenced":
				next.Submission.Units[0].Inputs = nil
			}
			output := encoded(contracts.WorkflowAdapterOutput{SchemaVersion: 1, Next: &next})
			if mode == "malformed" {
				output = []byte("not JSON")
			} else if mode == "invalid-base64" {
				output = bytes.Replace(output, []byte(`"data_base64":"`), []byte(`"data_base64":"?`), 1)
			} else if mode == "canonical-expansion" {
				limit = 2048
				reason := strings.Repeat("<", 400)
				output = []byte(fmt.Sprintf(`{"schema_version":1,"stop_reason":%q}`, reason))
				canonical := encoded(contracts.WorkflowAdapterOutput{SchemaVersion: 1, StopReason: reason})
				if len(output) > limit || len(canonical) <= limit {
					t.Fatal("fixture does not isolate canonical encoding expansion")
				}
			}
			if strings.Contains(mode, "base64-bound") && (len(data) >= limit || len(output) <= limit) {
				t.Fatalf("fixture does not isolate whole encoded/base64 output: raw=%d encoded=%d limit=%d", len(data), len(output), limit)
			}
			input := x.input
			input.Settings = workflowArtifact(t, f.c, output)
			a := f.approved
			a.cfg.MaxMetadataBytes = limit
			if _, err := f.c.invokeWorkflowAdapter(context.Background(), a, input); err == nil {
				t.Fatal("invalid inline output accepted")
			}
		})
	}
	if n := workflowCount(t, f.c, `SELECT count(*) FROM workflow_intents`); n != 0 {
		t.Fatal("invalid output persisted", n)
	}
	if n := workflowCount(t, f.c, `SELECT count(*) FROM validator_claims WHERE exited=0`); n != 0 {
		t.Fatal("invalid output leaked child reservation", n)
	}
}

func TestWorkflowMetadataLegacyInjectionAndPrescribedStopControls(t *testing.T) {
	data := []byte(`{"new-spec":true}`)
	ref := contracts.Artifact{Digest: contracts.Hash(data), Size: int64(len(data)), MediaType: "application/json"}
	for _, mode := range []string{"legacy-injection", "reference-stop", "legacy-stop"} {
		t.Run(mode, func(t *testing.T) {
			out := contracts.WorkflowAdapterOutput{SchemaVersion: 1, StopReason: "finished"}
			if mode == "legacy-injection" {
				// This is structurally valid reference-mode output. A legacy
				// registration still must not gain inline-publication rights.
				next := contracts.WorkflowNext{Submission: workflowGraph("second"), ApplicationState: &ref, MetadataArtifacts: []contracts.WorkflowMetadataArtifact{{Artifact: ref, Data: data}}}
				next.Submission.Units[0].Inputs = []contracts.Artifact{ref}
				out.StopReason, out.Next = "", &next
				if err := out.Validate(); err != nil {
					t.Fatal("injection fixture is not structurally valid", err)
				}
			}
			f := newWorkflowMetadataFixture(t, "echo", encoded(out), mode == "reference-stop")
			err := f.c.advanceWorkflow(context.Background(), f.approved, "workflow")
			if mode == "legacy-injection" {
				if err == nil || workflowCount(t, f.c, `SELECT count(*) FROM workflow_intents`) != 0 {
					t.Fatal("legacy workflow gained publication rights", err)
				}
			} else {
				status, statusErr := f.c.WorkflowStatus(context.Background(), "workflow")
				if err != nil || statusErr != nil || status.State != "completed" || status.Reason != "finished" {
					t.Fatal("prescribed stop failed", err, statusErr, status)
				}
			}
			var n int
			if err := f.c.db.QueryRow(`SELECT count(*) FROM artifacts WHERE digest=?`, ref.Digest).Scan(&n); err != nil || n != 0 {
				t.Fatal("stop/legacy output published an artifact", n, err)
			}
			if n := workflowCount(t, f.c, `SELECT count(*) FROM runs`); n != 1 {
				t.Fatal("stop/injection created a successor", n)
			}
		})
	}
}

func workflowMetadataAssertPublished(t *testing.T, f *workflowFixture, out contracts.WorkflowAdapterOutput, want int) {
	t.Helper()
	for i, file := range out.Next.MetadataArtifacts {
		var count int
		if err := f.c.db.QueryRow(`SELECT count(*) FROM artifacts WHERE digest=? AND size=?`, file.Artifact.Digest, file.Artifact.Size).Scan(&count); err != nil {
			t.Fatal(err)
		}
		expected := 0
		if i < want {
			expected = 1
		}
		if count != expected {
			t.Fatalf("published metadata %d count=%d want=%d", i, count, expected)
		}
		if expected == 1 {
			reader, err := f.c.store.Open(file.Artifact.Digest)
			if err != nil {
				t.Fatal(err)
			}
			b, readErr := io.ReadAll(reader)
			closeErr := reader.Close()
			if readErr != nil || closeErr != nil || !bytes.Equal(b, file.Data) {
				t.Fatalf("frozen published bytes changed: %v %v", readErr, closeErr)
			}
		}
	}
}

func TestWorkflowMetadataIntentPublicationCrashReplay(t *testing.T) {
	for _, boundary := range []string{"intent", "publication", "submit"} {
		t.Run(boundary, func(t *testing.T) {
			f := newWorkflowMetadataFixture(t, "derive", nil, true)
			sentinel := errors.New("synthetic crash")
			intentCommitted, injected := false, false
			f.c.testCommitBoundary = func(op string, after bool) error {
				if op == "workflow-intent" && after {
					intentCommitted = true
				}
				if !injected && (boundary == "intent" && op == "workflow-intent" && after || boundary == "publication" && intentCommitted && op == "artifact-publication" && after || boundary == "submit" && op == "request" && !after) {
					injected = true
					return sentinel
				}
				return nil
			}
			if err := f.c.advanceWorkflow(context.Background(), f.approved, "workflow"); !errors.Is(err, sentinel) || !injected {
				t.Fatalf("crash not injected: %v %v", err, injected)
			}
			f.c.testCommitBoundary = nil
			frozen := workflowCancelReadIntent(t, f.c)
			x := workflowLoad(t, f.c)
			wantPublished := map[string]int{"intent": 0, "publication": 1, "submit": 2}[boundary]
			workflowMetadataAssertPublished(t, f, *x.output, wantPublished)
			if n := workflowCount(t, f.c, `SELECT count(*) FROM runs`); n != 1 {
				t.Fatalf("successor before publication/commit: %d", n)
			}
			if err := f.c.Close(); err != nil {
				t.Fatal(err)
			}
			var err error
			f.c, err = Open(f.cfg)
			if err != nil {
				t.Fatal(err)
			}
			// If replay accidentally invokes the adapter it cannot Start. Its
			// approval identity remains unchanged, as required by the workflow.
			a := f.approved
			a.executable = filepath.Join(f.cfg.Root, "must-not-execute")
			if boundary == "intent" {
				smaller := a
				smaller.cfg.MaxMetadataBytes = len(encoded(*x.output)) - 1
				if err = f.c.advanceWorkflow(context.Background(), smaller, "workflow"); err == nil {
					t.Fatal("replay ignored current whole-output approval limit")
				}
				workflowMetadataAssertPublished(t, f, *x.output, 0)
			}
			for range 2 {
				if err = f.c.advanceWorkflow(context.Background(), a, "workflow"); err != nil {
					t.Fatal(err)
				}
			}
			retained := workflowCancelReadIntent(t, f.c)
			if !bytes.Equal(frozen.input, retained.input) || !bytes.Equal(frozen.output, retained.output) || frozen.request != retained.request || !retained.created.Valid || retained.created.String != "second" {
				t.Fatal("intent bytes/request changed on replay")
			}
			workflowMetadataAssertPublished(t, f, *x.output, 2)
			if n := workflowCount(t, f.c, `SELECT count(*) FROM runs`); n != 2 {
				t.Fatalf("exactly one successor: runs=%d", n)
			}
			if n := workflowCount(t, f.c, `SELECT count(*) FROM validator_claims WHERE started=1`); n != 1 {
				t.Fatalf("adapter rerun: %d", n)
			}
		})
	}
}

func TestWorkflowMetadataPublicationCancellationAndAdmission(t *testing.T) {
	for _, mode := range []string{"cancel-intent", "cancel-publication", "capacity"} {
		t.Run(mode, func(t *testing.T) {
			f := newWorkflowMetadataFixture(t, "derive", nil, true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			intentCommitted := false
			f.c.testCommitBoundary = func(op string, after bool) error {
				if op == "workflow-intent" && after {
					intentCommitted = true
					if mode == "capacity" {
						return errors.New("pause after intent")
					}
					if mode == "cancel-intent" {
						cancel()
					}
				}
				if op == "artifact-publication" && after && intentCommitted && mode == "cancel-publication" {
					cancel()
				}
				return nil
			}
			err := f.c.advanceWorkflow(ctx, f.approved, "workflow")
			f.c.testCommitBoundary = nil
			if err == nil || mode != "capacity" && !errors.Is(err, context.Canceled) {
				t.Fatalf("expected interrupted publication: %v", err)
			}
			frozen := workflowCancelReadIntent(t, f.c)
			x := workflowLoad(t, f.c)
			want := 0
			if mode == "cancel-publication" {
				want = 1
			}
			workflowMetadataAssertPublished(t, f, *x.output, want)
			if mode == "capacity" {
				var releases []func()
				for range f.cfg.ResourcePolicy.TransferSlots {
					_, release, err := f.c.BeginArtifactTransfer(context.Background(), "")
					if err != nil {
						t.Fatal(err)
					}
					releases = append(releases, release)
					t.Cleanup(release)
				}
				if err = f.c.advanceWorkflow(context.Background(), f.approved, "workflow"); !errors.Is(err, ErrControllerCapacity) {
					t.Fatalf("publication bypassed ingress admission: %v", err)
				}
				wait, done := context.WithTimeout(context.Background(), 300*time.Millisecond)
				err = f.c.RunWorkflows(wait, f.adapter)
				done()
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("service did not keep capacity as a wait: %v", err)
				}
				if n := workflowCount(t, f.c, `SELECT adapter_attempts FROM workflows WHERE id='workflow'`); n != 0 {
					t.Fatal("capacity wait consumed adapter attempts", n)
				}
				for _, release := range releases {
					release()
				}
				workflowMetadataAssertPublished(t, f, *x.output, 0)
			}
			if n := workflowCount(t, f.c, `SELECT count(*) FROM runs`); n != 1 {
				t.Fatal("interruption created successor", n)
			}
			if retained := workflowCancelReadIntent(t, f.c); !reflect.DeepEqual(retained, frozen) {
				t.Fatal("interruption changed frozen intent")
			}
			if err = f.c.advanceWorkflow(context.Background(), f.approved, "workflow"); err != nil {
				t.Fatal(err)
			}
			workflowMetadataAssertPublished(t, f, *x.output, 2)
			if n := workflowCount(t, f.c, `SELECT count(*) FROM validator_claims WHERE started=1`); n != 1 {
				t.Fatal("publication recovery reran adapter", n)
			}
		})
	}
}
