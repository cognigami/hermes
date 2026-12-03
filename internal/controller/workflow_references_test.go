package controller

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
)

// These fixtures use metadata and inert catalog bytes only, with no executable
// build, provider, agent, validator process or application payload read.
func newWorkflowReferencesFixture(t *testing.T, referenceMode, decision bool, units int) *workflowFixture {
	t.Helper()
	f := &workflowFixture{cfg: Config{ResourcePolicy: fixtureResourcePolicy([]string{"worker"}), Root: filepath.Join(t.TempDir(), "controller"), Workers: []string{"worker"}, Profile: "synthetic-local", Runtime: "synthetic-v1", Validator: "synthetic-v1", ValidatorArgv: []string{"/usr/bin/true"}, MaxArtifactBytes: 1 << 20}}
	var err error
	f.c, err = Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.c.Close() })
	if err = f.c.InstallWorkflows(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.adapter = WorkflowAdapterConfig{Contract: "references-v1", RuntimeDigest: contracts.Hash([]byte("inert adapter"))}
	f.decision = workflowArtifact(t, f.c, []byte(`{"outcome":"unavailable"}`))
	initial := workflowGraph("first")
	for i := 1; i < units; i++ {
		u := initial.Units[0]
		u.UnitID = fmt.Sprintf("additional-%d-unit", i)
		u.SpecDigest = contracts.Hash([]byte(u.UnitID))
		initial.Units = append(initial.Units, u)
		initial.Packages[0].Units = append(initial.Packages[0].Units, contracts.UnitRef{UnitID: u.UnitID, SpecDigest: u.SpecDigest})
	}
	f.registration = contracts.WorkflowRegistration{SchemaVersion: 1, RequestID: "register", WorkflowID: "workflow", Contract: f.adapter.Contract, RuntimeDigest: f.adapter.RuntimeDigest, Settings: workflowArtifact(t, f.c, []byte(`{}`)), Initial: initial}
	if referenceMode {
		state := workflowArtifact(t, f.c, []byte(`{"stage":0}`))
		f.registration.ApplicationState = &state
	}
	if decision {
		f.registration.DecisionUnit = initial.Units[0].UnitID
		f.registration.DecisionPath = "decision.json"
	}
	if _, err = f.c.RegisterWorkflow(context.Background(), f.registration, f.adapter); err != nil {
		t.Fatal(err)
	}
	f.next = contracts.WorkflowNext{Submission: workflowGraph("second"), ApplicationState: f.registration.ApplicationState}
	if decision {
		f.next.DecisionUnit = f.next.Submission.Units[0].UnitID
		f.next.DecisionPath = "decision.json"
	}
	return f
}

func workflowReferencesAccept(t *testing.T, f *workflowFixture, run, unit, outcome string, files []contracts.ResultFile) contracts.Candidate {
	t.Helper()
	var definition []byte
	if err := f.c.db.QueryRow(`SELECT d.definition FROM run_units u JOIN definitions d ON d.unit_id=u.unit_id WHERE u.run_id=? AND u.unit_id=?`, run, unit).Scan(&definition); err != nil {
		t.Fatal(err)
	}
	var u contracts.Unit
	if err := json.Unmarshal(definition, &u); err != nil {
		t.Fatal(err)
	}
	v := contracts.Candidate{SchemaVersion: 1, UnitID: u.UnitID, SpecDigest: u.SpecDigest, AssignmentID: run + "-" + unit + "-assignment", AttemptID: run + "-" + unit + "-attempt", Outcome: outcome, Files: files}
	if err := v.Validate(); err != nil {
		t.Fatal(err)
	}
	digest, err := contracts.Digest(v)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	readyExec(t, tx, `INSERT INTO assignments(id,run_id,worker,session,manifest) VALUES(?,?,'worker','session',?)`, v.AssignmentID, run, encoded(contracts.Assignment{AssignmentID: v.AssignmentID, RunID: run, TerminateAt: time.Now().Add(time.Minute)}))
	readyExec(t, tx, `INSERT INTO owners VALUES(?,?,?)`, run, unit, v.AssignmentID)
	readyExec(t, tx, `INSERT INTO candidates(digest,run_id,unit_id,assignment_id,manifest,output_digest,state) VALUES(?,?,?,?,?,'output','valid')`, digest, run, unit, v.AssignmentID, encoded(v))
	readyExec(t, tx, `INSERT INTO acceptances VALUES(?,?,?,?, '{}')`, run, unit, digest, u.Validator)
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return v
}

func workflowReferencesSnapshot(c *Controller) (workflowSnapshot, error) {
	tx, err := c.db.Begin()
	if err != nil {
		return workflowSnapshot{}, err
	}
	defer tx.Rollback()
	return workflowSnapshotFor(tx, "workflow")
}

func workflowReferencesPersist(t *testing.T, c *Controller, x workflowSnapshot, output contracts.WorkflowAdapterOutput, commit bool) error {
	t.Helper()
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err = persistWorkflowIntent(tx, x, output); err != nil {
		return err
	}
	if commit {
		return tx.Commit()
	}
	return nil
}

func TestWorkflowReferencesAllAcceptedAndExactCandidateOrder(t *testing.T) {
	f := newWorkflowReferencesFixture(t, true, false, 2)
	if _, err := workflowReferencesSnapshot(f.c); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("missing acceptance: %v", err)
	}
	files := []contracts.ResultFile{{Path: "z-last.json", Artifact: f.decision}, {Path: "a-first.json", Artifact: *f.registration.ApplicationState}}
	first := workflowReferencesAccept(t, f, "first", "first-unit", "unavailable", files)
	if _, err := workflowReferencesSnapshot(f.c); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("partial acceptance: %v", err)
	}
	second := workflowReferencesAccept(t, f, "first", "additional-1-unit", "no_solution", files)
	f.c.store.TestObserveOpen = func(digest string) { t.Errorf("unexpected payload open %s", digest) }
	var anchor, decisionPath string
	if err := f.c.db.QueryRow(`SELECT decision_unit,decision_path FROM workflow_stages WHERE workflow_id='workflow' AND ordinal=0`).Scan(&anchor, &decisionPath); err != nil {
		t.Fatal(err)
	}
	if anchor != "additional-1-unit" || decisionPath != "" {
		t.Fatalf("metadata-only FK anchor is not deterministic membership: %q %q", anchor, decisionPath)
	}
	x := workflowLoad(t, f.c)
	if x.input.Decision != (contracts.Artifact{}) || x.input.DecisionFile != "" || x.input.CandidateDigest != "" {
		t.Fatalf("FK anchor became a decision: %+v", x.input)
	}
	for _, name := range []string{"decision", "decision_file", "candidate_digest"} {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(encoded(x.input), &fields); err != nil {
			t.Fatal(err)
		}
		if _, exists := fields[name]; exists {
			t.Fatalf("metadata-only input includes %s", name)
		}
	}
	var manifest contracts.WorkflowAcceptedResults
	if err := json.Unmarshal(x.acceptedResultsBytes, &manifest); err != nil {
		t.Fatal(err)
	}
	if err := manifest.Validate(); err != nil {
		t.Fatal(err)
	}
	if manifest.RunID != "first" || manifest.WorkflowID != "workflow" || manifest.Stage != 0 || len(manifest.Results) != 2 {
		t.Fatalf("manifest: %+v", manifest)
	}
	for i, expected := range []contracts.Candidate{second, first} {
		got := manifest.Results[i]
		digest, _ := contracts.Digest(expected)
		if !reflect.DeepEqual(got.Candidate, expected) || got.CandidateDigest != digest || got.Validator != "synthetic-v1" {
			t.Fatalf("canonical candidate changed: %+v != %+v", got, expected)
		}
	}
	if x.input.AcceptedResults.Digest != contracts.Hash(x.acceptedResultsBytes) || x.input.AcceptedResults.Size != int64(len(x.acceptedResultsBytes)) || *x.input.ApplicationState != *f.registration.ApplicationState {
		t.Fatal("input references differ from snapshot bytes")
	}
	if err := f.c.publishWorkflowInput(context.Background(), x); err != nil {
		t.Fatal(err)
	}
	f.c.store.TestObserveOpen = nil
	file, err := f.c.store.Open(x.input.AcceptedResults.Digest)
	if err != nil {
		t.Fatal(err)
	}
	published, readErr := io.ReadAll(file)
	if err = errors.Join(readErr, file.Close()); err != nil {
		t.Fatal(err)
	}
	if string(published) != string(x.acceptedResultsBytes) {
		t.Fatal("published manifest differs")
	}
	if n := workflowCount(t, f.c, `SELECT count(*) FROM assignment_output_blobs`); n != 0 {
		t.Fatalf("manifest publication charged science assignment: %d", n)
	}
}

func TestWorkflowReferencesCarryAuthority(t *testing.T) {
	f := newWorkflowReferencesFixture(t, true, false, 1)
	updated := workflowArtifact(t, f.c, []byte(`{"stage":1}`))
	workflowReferencesAccept(t, f, "first", "first-unit", "success", []contracts.ResultFile{{Path: "new-state.json", Artifact: updated}})
	arbitrary := workflowArtifact(t, f.c, []byte(`{"unvalidated":true}`))
	x := workflowLoad(t, f.c)
	for _, tc := range []struct {
		name   string
		state  *contracts.Artifact
		inline bool
		want   bool
	}{
		{"retain", f.registration.ApplicationState, false, true},
		{"accepted-update", &updated, false, true},
		{"missing-explicit-carry", nil, false, false},
		{"arbitrary-catalog-state", &arbitrary, false, false},
		{"inline-generated-state", &arbitrary, true, false},
		{"known-state-identical-inline", &updated, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next := contracts.WorkflowNext{Submission: workflowGraph("second"), ApplicationState: tc.state}
			if tc.inline {
				data := []byte(`{"unvalidated":true}`)
				if tc.want {
					data = []byte(`{"stage":1}`)
				}
				next.Submission.Units[0].Inputs = []contracts.Artifact{*tc.state}
				next.MetadataArtifacts = []contracts.WorkflowMetadataArtifact{{Artifact: *tc.state, Data: data}}
			}
			err := workflowReferencesPersist(t, f.c, x, contracts.WorkflowAdapterOutput{SchemaVersion: 1, Next: &next}, false)
			if (err == nil) != tc.want {
				t.Fatalf("intent validation = %v, want success %v", err, tc.want)
			}
		})
	}
	// Metadata equality includes the complete Artifact, not merely its digest.
	wrongMedia := updated
	wrongMedia.MediaType = "application/not-the-accepted-type"
	next := f.next
	next.ApplicationState = &wrongMedia
	if err := workflowReferencesPersist(t, f.c, x, contracts.WorkflowAdapterOutput{SchemaVersion: 1, Next: &next}, false); err == nil {
		t.Fatal("changed accepted metadata authorized state")
	}
}

func TestWorkflowReferencesCommittedCarryReopenAndMetadataOnlySuccessor(t *testing.T) {
	for _, update := range []bool{false, true} {
		t.Run(fmt.Sprintf("update-%v", update), func(t *testing.T) {
			f := newWorkflowReferencesFixture(t, true, false, 1)
			acceptedState := workflowArtifact(t, f.c, []byte(`{"stage":1}`))
			workflowReferencesAccept(t, f, "first", "first-unit", "unavailable", []contracts.ResultFile{{Path: "state.json", Artifact: acceptedState}})
			x := workflowLoad(t, f.c)
			next := f.next
			if update {
				next.ApplicationState = &acceptedState
			}
			if err := workflowReferencesPersist(t, f.c, x, contracts.WorkflowAdapterOutput{SchemaVersion: 1, Next: &next}, true); err != nil {
				t.Fatal(err)
			}
			if _, err := f.c.db.Exec(`UPDATE candidates SET manifest='invalid historical metadata' WHERE run_id='first'`); err != nil {
				t.Fatal(err)
			}
			if err := f.c.Close(); err != nil {
				t.Fatal(err)
			}
			var err error
			f.c, err = Open(f.cfg)
			if err != nil {
				t.Fatal(err)
			}
			f.c.store.TestObserveOpen = func(string) { t.Error("historical payload opened") }
			persisted := workflowLoad(t, f.c)
			if persisted.output == nil || string(encoded(persisted.input)) != string(encoded(x.input)) || *persisted.output.Next.ApplicationState != *next.ApplicationState {
				t.Fatal("committed carry/input changed after reopen")
			}
			if err = f.c.publishWorkflowInput(context.Background(), persisted); err != nil {
				t.Fatal(err)
			}
			if err = f.c.createWorkflowSuccessor(context.Background(), persisted); err != nil {
				t.Fatal(err)
			}
			if err = f.c.createWorkflowSuccessor(context.Background(), persisted); err != nil {
				t.Fatal("successor request replay", err)
			}
			var anchor, path string
			if err = f.c.db.QueryRow(`SELECT decision_unit,decision_path FROM workflow_stages WHERE workflow_id='workflow' AND ordinal=1`).Scan(&anchor, &path); err != nil {
				t.Fatal(err)
			}
			if anchor != "second-unit" || path != "" {
				t.Fatalf("metadata-only successor storage %q %q", anchor, path)
			}
			workflowReferencesAccept(t, f, "second", "second-unit", "no_solution", []contracts.ResultFile{{Path: "not-a-decision.json", Artifact: f.decision}})
			y := workflowLoad(t, f.c)
			if *y.input.ApplicationState != *next.ApplicationState || y.input.DecisionFile != "" || y.input.Decision != (contracts.Artifact{}) || y.input.CandidateDigest != "" {
				t.Fatalf("successor carry/decision: %+v", y.input)
			}
			var manifest contracts.WorkflowAcceptedResults
			if err = json.Unmarshal(y.acceptedResultsBytes, &manifest); err != nil || manifest.RunID != "second" || len(manifest.Results) != 1 || manifest.Results[0].Candidate.UnitID != "second-unit" {
				t.Fatalf("historical candidate entered new stage: %+v %v", manifest, err)
			}
			if !update {
				third := contracts.WorkflowNext{Submission: workflowGraph("third"), ApplicationState: &acceptedState}
				if err = workflowReferencesPersist(t, f.c, y, contracts.WorkflowAdapterOutput{SchemaVersion: 1, Next: &third}, false); err == nil {
					t.Fatal("old accepted state outside current carry/current stage authorized update")
				}
			}
		})
	}
}

func TestWorkflowReferencesTwoPackingSuccessorsCarryExactCatalogue(t *testing.T) {
	f := newWorkflowReferencesFixture(t, true, false, 1)
	// Catalogue interpretation belongs to the application. Hermes must preserve
	// these exact accepted references, including inherited chunks, across stages.
	firstCatalogue := workflowArtifact(t, f.c, []byte(`{"chunks":["inherited","first"]}`))
	secondCatalogue := workflowArtifact(t, f.c, []byte(`{"chunks":["inherited","first","second"]}`))
	for i, stage := range []struct {
		run, next string
		state     contracts.Artifact
	}{{"first", "second", firstCatalogue}, {"second", "third", secondCatalogue}} {
		workflowReferencesAccept(t, f, stage.run, stage.run+"-unit", "available", []contracts.ResultFile{{Path: "catalogue.json", Artifact: stage.state}})
		x := workflowLoad(t, f.c)
		if x.input.Stage != int64(i) {
			t.Fatalf("unexpected stage %+v", x.input)
		}
		next := contracts.WorkflowNext{Submission: workflowGraph(stage.next), ApplicationState: &stage.state}
		if err := workflowReferencesPersist(t, f.c, x, contracts.WorkflowAdapterOutput{SchemaVersion: 1, Next: &next}, true); err != nil {
			t.Fatal(err)
		}
		if err := f.c.Close(); err != nil {
			t.Fatal(err)
		}
		var err error
		f.c, err = Open(f.cfg)
		if err != nil {
			t.Fatal(err)
		}
		committed := workflowLoad(t, f.c)
		if err = f.c.createWorkflowSuccessor(context.Background(), committed); err != nil {
			t.Fatal(err)
		}
		if err = f.c.createWorkflowSuccessor(context.Background(), committed); err != nil {
			t.Fatal("duplicate successor replay", err)
		}
	}
	workflowReferencesAccept(t, f, "third", "third-unit", "unavailable", []contracts.ResultFile{{Path: "unavailable.json", Artifact: f.decision}})
	f.c.store.TestObserveOpen = func(string) { t.Error("historical scientific payload opened") }
	final := workflowLoad(t, f.c)
	if final.input.Stage != 2 || *final.input.ApplicationState != secondCatalogue || final.input.DecisionFile != "" {
		t.Fatalf("second catalogue/metadata-only designation lost: %+v", final.input)
	}
	if workflowCount(t, f.c, `SELECT count(*) FROM runs`) != 3 || workflowCount(t, f.c, `SELECT count(*) FROM workflow_intents`) != 2 {
		t.Fatal("packing successors duplicated")
	}
}

func TestWorkflowReferencesCanonicalMetadataRejectsCorruption(t *testing.T) {
	f := newWorkflowReferencesFixture(t, true, true, 1)
	candidate := workflowReferencesAccept(t, f, "first", "first-unit", "success", []contracts.ResultFile{{Path: "decision.json", Artifact: f.decision}, {Path: "state.json", Artifact: *f.registration.ApplicationState}})
	x := workflowLoad(t, f.c)
	if x.input.Decision != f.decision || x.input.CandidateDigest == "" || x.input.DecisionFile != "decision.json" {
		t.Fatalf("explicit decision staging lost: %+v", x.input)
	}
	reordered := candidate
	reordered.Files = []contracts.ResultFile{candidate.Files[1], candidate.Files[0]}
	for _, tc := range []struct {
		name  string
		query string
		args  []any
	}{
		{"validator", `UPDATE acceptances SET validator='wrong'`, nil},
		{"candidate-digest-file-order", `UPDATE candidates SET manifest=?`, []any{encoded(reordered)}},
		{"definition-spec", `UPDATE definitions SET spec=?`, []any{contracts.Hash([]byte("other"))}},
		{"catalog-size", `UPDATE artifacts SET size=size+1 WHERE digest=?`, []any{f.decision.Digest}},
		{"candidate-unit-binding", `UPDATE candidates SET assignment_id='wrong'`, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := f.c.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if tc.name == "candidate-unit-binding" {
				readyExec(t, tx, `INSERT INTO assignments(id,run_id,worker,session,manifest) VALUES('wrong','first','worker','session','{}')`)
			}
			readyExec(t, tx, tc.query, tc.args...)
			if _, err = workflowSnapshotFor(tx, "workflow"); err == nil {
				t.Fatal("corrupt canonical metadata accepted")
			}
		})
	}
}

func TestWorkflowReferencesIntentRechecksCanonicalMetadata(t *testing.T) {
	f := newWorkflowReferencesFixture(t, true, false, 1)
	workflowReferencesAccept(t, f, "first", "first-unit", "success", []contracts.ResultFile{{Path: "state.json", Artifact: f.decision}})
	x := workflowLoad(t, f.c)
	if _, err := f.c.db.Exec(`UPDATE acceptances SET validator='changed-after-snapshot'`); err != nil {
		t.Fatal(err)
	}
	if err := workflowReferencesPersist(t, f.c, x, contracts.WorkflowAdapterOutput{SchemaVersion: 1, Next: &f.next}, true); err == nil {
		t.Fatal("stale canonical snapshot authorized persisted intent")
	}
	if n := workflowCount(t, f.c, `SELECT count(*) FROM workflow_intents`); n != 0 {
		t.Fatalf("stale intent persisted: %d", n)
	}
}

func TestWorkflowReferencesManifestBoundDoesNotTruncate(t *testing.T) {
	f := newWorkflowReferencesFixture(t, true, false, 2)
	files := make([]contracts.ResultFile, 180)
	for i := range files {
		files[i] = contracts.ResultFile{Path: fmt.Sprintf("%03d-%s.json", i, strings.Repeat("x", 3000)), Artifact: f.decision}
	}
	for _, unit := range f.registration.Initial.Units {
		workflowReferencesAccept(t, f, "first", unit.UnitID, "success", files)
	}
	if _, err := workflowReferencesSnapshot(f.c); err == nil || !strings.Contains(err.Error(), "metadata limit") {
		t.Fatalf("oversized combined manifest: %v", err)
	}
	if n := workflowCount(t, f.c, `SELECT count(*) FROM acceptances`); n != 2 {
		t.Fatal("manifest bound modified acceptances")
	}
	if n := workflowCount(t, f.c, `SELECT count(*) FROM workflow_intents`); n != 0 {
		t.Fatal("oversized stage produced intent")
	}
}

func TestWorkflowReferencesRegistrationRequiresCatalogedBoundedState(t *testing.T) {
	f := newWorkflowReferencesFixture(t, true, false, 1)
	for _, tc := range []struct {
		name  string
		state contracts.Artifact
	}{
		{"uncataloged", contracts.Artifact{Digest: contracts.Hash([]byte("unknown")), Size: 7, MediaType: "application/json"}},
		{"oversized", contracts.Artifact{Digest: contracts.Hash([]byte("huge")), Size: contracts.MaxMetadataBytes + 1, MediaType: "application/json"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := f.registration
			r.RequestID = "register-" + tc.name
			r.WorkflowID = "workflow-" + tc.name
			r.Initial = workflowGraph(tc.name)
			r.ApplicationState = &tc.state
			if _, err := f.c.RegisterWorkflow(context.Background(), r, f.adapter); err == nil {
				t.Fatal("invalid initial state accepted")
			}
		})
	}
	if n := workflowCount(t, f.c, `SELECT count(*) FROM runs`); n != 1 {
		t.Fatalf("failed registration created runs: %d", n)
	}
}

func TestWorkflowReferencesLegacyUnchangedAndNewFieldsRejected(t *testing.T) {
	f := newWorkflowReferencesFixture(t, false, true, 1)
	workflowReferencesAccept(t, f, "first", "first-unit", "success", []contracts.ResultFile{{Path: "decision.json", Artifact: f.decision}})
	x := workflowLoad(t, f.c)
	if x.input.AcceptedResults != nil || x.input.ApplicationState != nil || len(x.acceptedResultsBytes) != 0 || x.input.Decision != f.decision {
		t.Fatalf("legacy input changed: %+v", x.input)
	}
	if err := f.c.publishWorkflowInput(context.Background(), x); err != nil {
		t.Fatal(err)
	}
	if err := workflowReferencesPersist(t, f.c, x, contracts.WorkflowAdapterOutput{SchemaVersion: 1, Next: &f.next}, false); err != nil {
		t.Fatal("legacy successor failed", err)
	}
	state := workflowArtifact(t, f.c, []byte(`{"new":true}`))
	for _, metadata := range []bool{false, true} {
		next := f.next
		next.ApplicationState = &state
		if metadata {
			next.Submission.Units[0].Inputs = []contracts.Artifact{state}
			next.MetadataArtifacts = []contracts.WorkflowMetadataArtifact{{Artifact: state, Data: []byte(`{"new":true}`)}}
		}
		if err := workflowReferencesPersist(t, f.c, x, contracts.WorkflowAdapterOutput{SchemaVersion: 1, Next: &next}, false); err == nil {
			t.Fatal("legacy workflow acquired reference mode")
		}
	}
}
