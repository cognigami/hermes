package contracts

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func workflowRef(data []byte) Artifact {
	return Artifact{Digest: Hash(data), Size: int64(len(data)), MediaType: "application/json"}
}

func referenceNext() WorkflowNext {
	state := workflowRef([]byte(`{"catalogue":[]}`))
	return WorkflowNext{
		Submission:       Submission{SchemaVersion: 1, RequestID: "request", RunID: "next", Units: []Unit{{SchemaVersion: 1, UnitID: "unit", SpecDigest: Hash([]byte("spec")), Operation: "pack", Runtime: "runtime", Validator: "validator"}}},
		ApplicationState: &state,
	}
}

func TestWorkflowReferenceOptInAndDecisionPair(t *testing.T) {
	state := workflowRef([]byte(`{}`))
	r := WorkflowRegistration{SchemaVersion: 1, RequestID: "request", WorkflowID: "workflow", Contract: "contract", RuntimeDigest: Hash([]byte("adapter")), Settings: state, ApplicationState: &state}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	legacy := r
	legacy.ApplicationState = nil
	if err := legacy.Validate(); err == nil {
		t.Fatal("legacy registration omitted required decision")
	}
	r.DecisionUnit = "unit"
	if err := r.Validate(); err == nil {
		t.Fatal("partial decision designation accepted")
	}
	r.DecisionPath = "decision.json"
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	oversize := state
	oversize.Size = MaxMetadataBytes + 1
	r.ApplicationState = &oversize
	if err := r.Validate(); err == nil {
		t.Fatal("oversize catalogue accepted")
	}
}

func TestWorkflowReferenceInputPathsAndOmittedDecision(t *testing.T) {
	ref := workflowRef([]byte(`{}`))
	input := WorkflowAdapterInput{SchemaVersion: 1, WorkflowID: "workflow", Contract: "contract", RuntimeDigest: Hash([]byte("adapter")), Settings: ref, SettingsFile: "settings.json", AcceptedResults: &ref, AcceptedResultsFile: "accepted-results.json", ApplicationState: &ref, ApplicationStateFile: "application-state.json"}
	if err := input.Validate(); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{`"decision":`, `"candidate_digest":`, `"decision_file":`} {
		if bytes.Contains(data, []byte(field)) {
			t.Fatalf("absent decision serialized %s: %s", field, data)
		}
	}
	var decoded WorkflowAdapterInput
	if err := Decode(bytes.NewReader(data), &decoded); err != nil {
		t.Fatal(err)
	}
	if err := decoded.Validate(); err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(*WorkflowAdapterInput){
		"duplicate path":     func(i *WorkflowAdapterInput) { i.ApplicationStateFile = i.AcceptedResultsFile },
		"traversal":          func(i *WorkflowAdapterInput) { i.AcceptedResultsFile = "../results.json" },
		"unpaired reference": func(i *WorkflowAdapterInput) { i.AcceptedResults = nil },
		"phantom decision":   func(i *WorkflowAdapterInput) { i.Decision = ref },
		"phantom candidate":  func(i *WorkflowAdapterInput) { i.CandidateDigest = ref.Digest },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			x := input
			mutate(&x)
			if err := x.Validate(); err == nil {
				t.Fatal("invalid reference input accepted")
			}
		})
	}
	input.Decision, input.DecisionFile, input.CandidateDigest = ref, "decision.json", ref.Digest
	if err := input.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestWorkflowInlineMetadataExactBytesAndScope(t *testing.T) {
	body := []byte("{\n  \"input\": \"new-reference\"\n}\n")
	metadata := WorkflowMetadataArtifact{Artifact: workflowRef(body), Data: body}
	next := referenceNext()
	next.Submission.Units[0].Inputs = []Artifact{metadata.Artifact}
	next.MetadataArtifacts = []WorkflowMetadataArtifact{metadata}
	output := WorkflowAdapterOutput{SchemaVersion: 1, Next: &next}
	if err := output.Validate(); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(output)
	if err != nil {
		t.Fatal(err)
	}
	var decoded WorkflowAdapterOutput
	if err := Decode(bytes.NewReader(data), &decoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded.Next.MetadataArtifacts[0].Data, body) {
		t.Fatal("inline exact bytes changed")
	}
	if err := decoded.Validate(); err != nil {
		t.Fatal(err)
	}
	bad := metadata
	bad.Artifact.Size++
	if err := bad.Validate(); err == nil {
		t.Fatal("wrong declared size accepted")
	}
	bad = metadata
	bad.Data = []byte(strings.Repeat("x", len(body)))
	if err := bad.Validate(); err == nil {
		t.Fatal("wrong digest accepted")
	}
	next.MetadataArtifacts = append(next.MetadataArtifacts, metadata)
	if err := next.Validate(); err == nil {
		t.Fatal("duplicate inline artifact accepted")
	}
	next.MetadataArtifacts = []WorkflowMetadataArtifact{metadata}
	next.Submission.Units[0].Inputs = nil
	if err := next.Validate(); err == nil {
		t.Fatal("unreferenced publication accepted")
	}
	next.Submission.Packages = []Package{{Preparation: []Artifact{metadata.Artifact}}}
	if err := next.Validate(); err != nil {
		t.Fatal(err)
	}
	next.ApplicationState = nil
	next.DecisionUnit, next.DecisionPath = "unit", "decision.json"
	if err := next.Validate(); err == nil {
		t.Fatal("legacy inline publication accepted")
	}
}

func TestWorkflowInlineBase64SharesWholeOutputBound(t *testing.T) {
	body := bytes.Repeat([]byte("x"), 800<<10)
	next := referenceNext()
	metadata := WorkflowMetadataArtifact{Artifact: workflowRef(body), Data: body}
	if err := metadata.Validate(); err != nil {
		t.Fatal(err)
	}
	next.Submission.Units[0].Inputs = []Artifact{metadata.Artifact}
	next.MetadataArtifacts = []WorkflowMetadataArtifact{metadata}
	if err := (WorkflowAdapterOutput{SchemaVersion: 1, Next: &next}).Validate(); err == nil {
		t.Fatal("base64 expansion bypassed whole output bound")
	}
}

func TestWorkflowManifestPreservesCandidateFileIdentity(t *testing.T) {
	ref := workflowRef([]byte(`{}`))
	candidate := Candidate{SchemaVersion: 1, UnitID: "unit", SpecDigest: Hash([]byte("spec")), AssignmentID: "assignment", AttemptID: "attempt", Outcome: "unavailable", Files: []ResultFile{{Path: "z-forecast.json", Artifact: ref}, {Path: "a-evidence.json", Artifact: ref}}}
	digest, _ := Digest(candidate)
	manifest := WorkflowAcceptedResults{SchemaVersion: 1, WorkflowID: "workflow", RunID: "run", Results: []WorkflowAcceptedResult{{CandidateDigest: digest, Validator: "validator", Candidate: candidate}}}
	if err := manifest.Validate(); err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(manifest)
	var decoded WorkflowAcceptedResults
	if err := Decode(bytes.NewReader(data), &decoded); err != nil {
		t.Fatal(err)
	}
	if err := decoded.Validate(); err != nil {
		t.Fatal(err)
	}
	if decoded.Results[0].Candidate.Files[0].Path != "z-forecast.json" {
		t.Fatal("candidate files were reordered")
	}
	decoded.Results[0].Candidate.Files[0], decoded.Results[0].Candidate.Files[1] = decoded.Results[0].Candidate.Files[1], decoded.Results[0].Candidate.Files[0]
	if err := decoded.Validate(); err == nil {
		t.Fatal("reordered candidate accepted as original digest")
	}
	manifest.Results = append(manifest.Results, manifest.Results[0])
	if err := manifest.Validate(); err == nil {
		t.Fatal("duplicate unit accepted")
	}
}
