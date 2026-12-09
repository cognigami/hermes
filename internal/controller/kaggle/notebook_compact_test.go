package kaggle

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os/exec"
	"path"
	"reflect"
	"strings"
	"testing"
	"time"

	"hermes/internal/agent"
	"hermes/internal/contracts"
)

func nbSharedInputBatch(t *testing.T) (StagePlan, TrustedBootstrapSpec) {
	t.Helper()
	plan, spec := nbFixture(t)
	bundle := &plan.Bundle.Bundle
	original := bundle.Members[0]
	budget := *original.Work.Budget
	budget.Approval.MaxAssignments = 4
	budget.Approval.Limits.CPUMilli = 4000
	allocation := original.Work.Assignment.Allocation
	allocation.Resources.CPUMilli = 900
	budget.Profiles = append([]contracts.ResourceProfile(nil), budget.Profiles...)
	budget.Profiles[0].Allocation = allocation
	shared := make([]contracts.Artifact, 70)
	bundle.Blobs = append([]contracts.Artifact(nil), bundle.Blobs[1:]...) // Original executable/support.
	for i := range shared {
		body := []byte(fmt.Sprintf("inert shared synthetic input %02d", i))
		shared[i] = contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/octet-stream"}
		bundle.Blobs = append(bundle.Blobs, shared[i])
	}
	bundle.Members = nil
	for member := 0; member < 4; member++ {
		units := make([]contracts.Unit, 20)
		refs := make([]contracts.UnitRef, len(units))
		for i := range units {
			units[i] = original.Work.Units[0]
			units[i].UnitID = fmt.Sprintf("member-%d-unit-%02d", member, i)
			units[i].SpecDigest = contracts.Hash([]byte("immutable spec " + units[i].UnitID))
			units[i].Inputs = append([]contracts.Artifact(nil), shared...)
			refs[i] = contracts.UnitRef{UnitID: units[i].UnitID, SpecDigest: units[i].SpecDigest}
		}
		pkg := *original.Work.Package
		pkg.PackageID = fmt.Sprintf("package-%d", member)
		pkg.Units = refs
		assignment := *original.Work.Assignment
		assignment.AssignmentID = fmt.Sprintf("assignment-%d", member)
		assignment.Units = refs
		assignment.Allocation = allocation
		assignment.PackageDigest, _ = contracts.Digest(pkg)
		assignmentDigest, _ := contracts.Digest(assignment)
		bundle.Members = append(bundle.Members, contracts.FiniteMember{AssignmentDigest: assignmentDigest, Work: contracts.Work{SchemaVersion: 1, Assignment: &assignment, Package: &pkg, Units: units, Budget: &budget}})
	}
	plan.Bundle.BundleDigest, _ = contracts.Digest(*bundle)
	plan.WorkersPerSession = 4
	spec.Input.BundleDigest = plan.Bundle.BundleDigest
	spec.Input.Inventory = append([]contracts.Artifact(nil), bundle.Blobs...)
	if err := plan.Bundle.Validate(); err != nil {
		t.Fatal("representative sealed batch must satisfy existing metadata/resource bounds", err)
	}
	return plan, spec
}

func TestNotebookCompactSharedInputBatchPreservesExactMetadataAndBounds(t *testing.T) {
	plan, spec := nbSharedInputBatch(t)
	before, err := json.Marshal(struct {
		Plan StagePlan
		Spec TrustedBootstrapSpec
	}{plan, spec})
	if err != nil {
		t.Fatal(err)
	}
	source, err := GenerateNotebook(plan, spec)
	if err != nil {
		t.Fatal("valid four-member, twenty-unit, seventy-shared-input batch must render", err)
	}
	again, err := GenerateNotebook(plan, spec)
	if err != nil || source != again || len(source.Text) > MaxPreparedSourceBytes || source.SHA256 != contracts.Hash([]byte(source.Text)) {
		t.Fatal("compact stamped source is nondeterministic or exceeds its unchanged bound", err)
	}
	cfg := nbConfiguration(t, source)
	bindings := append([]agent.FiniteRuntimeBinding(nil), spec.Runtimes...)
	for i := range bindings {
		bindings[i].Argv = append([]string(nil), bindings[i].Argv...)
		bindings[i].Argv[0] = path.Join(spec.MetadataDirectory, "exec-"+bindings[i].Reference.Executable.Digest)
	}
	want := map[string]any{
		"sealed-bundle.json":     plan.Bundle,
		"approved-profile.json":  plan.Bundle.Bundle.KaggleCPU.Profile,
		"approved-runtimes.json": bindings,
		"input-manifest.json":    spec.Input.Inventory,
	}
	if len(cfg.Metadata) != len(want) {
		t.Fatal("compact configuration changed the four-file deployment contract")
	}
	type metadataIdentity struct {
		SHA256 string `json:"sha256"`
		Size   int    `json:"size"`
	}
	identities := map[string]metadataIdentity{}
	var sealedBytes int
	for _, file := range cfg.Metadata {
		value, exists := want[file.Name]
		if !exists {
			t.Fatal("unknown or repeated metadata file", file.Name)
		}
		expected, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		body, err := base64.StdEncoding.DecodeString(file.Body)
		if err != nil || !bytes.Equal(body, expected) || contracts.Hash(body) != contracts.Hash(expected) || len(body) > contracts.MaxMetadataBytes || int64(len(body)) > spec.MaxArtifactBytes {
			t.Fatal("compaction changed exact original metadata bytes/hash or per-file bound", file.Name, err)
		}
		identities[file.Name] = metadataIdentity{SHA256: contracts.Hash(expected), Size: len(expected)}
		if file.Name == "sealed-bundle.json" {
			sealedBytes = len(body)
		}
		delete(want, file.Name)
	}
	if len(want) != 0 || sealedBytes >= contracts.MaxMetadataBytes || cfg.DeploymentBudgetBytes != spec.DeploymentBudgetBytes || cfg.MaxArtifactBytes != spec.MaxArtifactBytes || cfg.Input != spec.Input.Ref || cfg.WorkersPerSession != 4 {
		t.Fatal("compaction changed issued metadata/input/deployment limits")
	}
	binding, err := CPUInputBinding(plan, spec.Input, spec.SubmissionKey)
	if err != nil {
		t.Fatal(err)
	}
	binding.PublicationPrefix, err = CPUOutputPrefix(spec.SavedWorkingRoot, spec.PublicationRoot)
	if err != nil || source.Binding != binding || cfg.ProfileDigest != binding.ProfileDigest || cfg.InputManifestDigest != binding.InputManifestDigest {
		t.Fatal("compression changed original source/input identity", err)
	}
	// Reconstruct the former transport of the SAME configuration, including
	// the unchanged stamp, to demonstrate the actual old 1MiB failure.
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	oldPrefix := strings.Replace(notebookPrefix, ", zlib", "", 1)
	oldPrefix = strings.Replace(oldPrefix, "json.loads(zlib.decompress(base64.b64decode(", "json.loads(base64.b64decode(", 1)
	oldSuffix := strings.Replace(notebookSuffix, `")))`, `"))`, 1)
	oldBody := oldPrefix + base64.StdEncoding.EncodeToString(raw) + oldSuffix
	stamp, _, _ := strings.Cut(source.Text, "\n")
	oldBytes := len(stamp) + 1 + len(oldBody)
	if oldBytes <= MaxPreparedSourceBytes {
		t.Fatal("representative batch no longer reproduces old encoded-source overflow", oldBytes)
	}
	if old, err := BindCPUPreparedSource(binding, oldBody); err == nil || err.Error() != "prepared source exceeds bound" || old.Text != "" {
		t.Fatal("former transport did not fail the unchanged final source bound", err)
	}
	physical := notebookPhysicalBytes(t, cfg)
	if physical > spec.DeploymentBudgetBytes {
		t.Fatal("compact transport bypassed full uncompressed deployment accounting")
	}
	spec.DeploymentBudgetBytes = physical
	if _, err = GenerateNotebook(plan, spec); err != nil {
		t.Fatal("exact uncompressed deployment budget must still fit", err)
	}
	spec.DeploymentBudgetBytes--
	if _, err = GenerateNotebook(plan, spec); err == nil {
		t.Fatal("compression permitted a one-byte-short physical deployment budget")
	}
	spec.DeploymentBudgetBytes = cfg.DeploymentBudgetBytes
	after, err := json.Marshal(struct {
		Plan StagePlan
		Spec TrustedBootstrapSpec
	}{plan, spec})
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("render mutated original metadata, rights, deadlines, argv or input inventory", err)
	}
	t.Logf("members=4 units/member=20 shared_refs/unit=70 sealed_metadata_bytes=%d raw_config_bytes=%d old_stamped_source_bytes=%d compact_stamped_source_bytes=%d deployment_bytes=%d source_cap=%d", sealedBytes, len(raw), oldBytes, len(source.Text), physical, MaxPreparedSourceBytes)
	// Execute only the actual generated import/CONFIG prefix, never deployment
	// or an agent/application. Go-side decoding alone cannot validate Python syntax.
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable; compact prefix not executed")
	}
	prefix, _, ok := strings.Cut(source.Text, "\n# No Kaggle-account")
	if !ok {
		t.Fatal("could not isolate generated CONFIG before deployment")
	}
	program := prefix + `
print(json.dumps({m["name"]: {"sha256": hashlib.sha256(base64.b64decode(m["body"])).hexdigest(), "size": len(base64.b64decode(m["body"]))} for m in CONFIG["metadata"]}, sort_keys=True))
`
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, python, "-c", program).CombinedOutput()
	if err != nil {
		t.Fatalf("generated compact Python CONFIG failed: %v: %s", err, output)
	}
	var actual map[string]metadataIdentity
	if err = json.Unmarshal(output, &actual); err != nil || !reflect.DeepEqual(actual, identities) {
		t.Fatal("actual Python prefix changed original metadata bytes/hashes/sizes", err)
	}
}
