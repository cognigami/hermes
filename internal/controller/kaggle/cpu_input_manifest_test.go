package kaggle

import (
	"bytes"
	"encoding/json"
	"math"
	"reflect"
	"sort"
	"testing"

	"hermes/internal/contracts"
)

func TestCPUInputManifestDeterministicPathsAndIndependentCopies(t *testing.T) {
	plan, spec := nbFixture(t)
	before, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	agentBefore := spec.AgentArtifact
	manifest, err := BuildCPUInputManifest(plan, spec.AgentArtifact)
	if err != nil {
		t.Fatal(err)
	}
	if err = manifest.Validate(plan, spec.AgentArtifact); err != nil {
		t.Fatal(err)
	}
	if manifest.SchemaVersion != 1 || manifest.BundleDigest != plan.Bundle.BundleDigest || len(manifest.Files) != len(plan.Bundle.Bundle.Blobs)+1 {
		t.Fatal("manifest does not cover original CPU bundle", manifest)
	}
	if manifest.Files[0] != (CPUInputFile{Path: "hermes-agent", Artifact: spec.AgentArtifact}) {
		t.Fatal("agent role changed")
	}
	paths := []string{}
	byDigest := map[string]contracts.Artifact{}
	for _, blob := range plan.Bundle.Bundle.Blobs {
		byDigest[blob.Digest] = blob
	}
	for _, file := range manifest.Files[1:] {
		if file.Path != "blobs/"+file.Artifact.Digest || byDigest[file.Artifact.Digest] != file.Artifact {
			t.Fatal("blob role or exact artifact changed", file)
		}
		paths = append(paths, file.Path)
		delete(byDigest, file.Artifact.Digest)
	}
	if len(byDigest) != 0 || !sort.StringsAreSorted(paths) {
		t.Fatal("missing or unordered original blobs", paths, byDigest)
	}
	again, err := BuildCPUInputManifest(plan, spec.AgentArtifact)
	if err != nil || !reflect.DeepEqual(manifest, again) {
		t.Fatal("same plan is not deterministic", err)
	}
	permuted := plan
	permuted.Bundle.Bundle.Blobs = append([]contracts.Artifact(nil), plan.Bundle.Bundle.Blobs...)
	sort.Slice(permuted.Bundle.Bundle.Blobs, func(i, j int) bool {
		return permuted.Bundle.Bundle.Blobs[i].Digest > permuted.Bundle.Bundle.Blobs[j].Digest
	})
	permuted.Bundle.BundleDigest, err = contracts.Digest(permuted.Bundle.Bundle)
	if err != nil {
		t.Fatal(err)
	}
	reordered, err := BuildCPUInputManifest(permuted, spec.AgentArtifact)
	if err != nil || !reflect.DeepEqual(manifest.Files, reordered.Files) {
		t.Fatal("sealed blob order leaked into input paths", err)
	}
	manifest.Files[0].Artifact.Size++
	manifest.Files[1].Path = "changed"
	if again.Files[0].Artifact != agentBefore || again.Files[1].Path == "changed" {
		t.Fatal("builds share mutable file storage")
	}
	after, err := json.Marshal(plan)
	if err != nil || !bytes.Equal(before, after) || spec.AgentArtifact != agentBefore {
		t.Fatal("builder or returned manifest mutated caller input", err)
	}
}

func TestCPUInputManifestRejectsAnyChangedBindingOrCoverage(t *testing.T) {
	plan, spec := nbFixture(t)
	original, err := BuildCPUInputManifest(plan, spec.AgentArtifact)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name   string
		change func(*CPUInputManifest)
	}{
		{"schema", func(m *CPUInputManifest) { m.SchemaVersion++ }},
		{"foreign-bundle", func(m *CPUInputManifest) { m.BundleDigest = contracts.Hash([]byte("foreign")) }},
		{"missing", func(m *CPUInputManifest) { m.Files = m.Files[:len(m.Files)-1] }},
		{"extra", func(m *CPUInputManifest) {
			m.Files = append(m.Files, CPUInputFile{Path: "extra", Artifact: spec.AgentArtifact})
		}},
		{"duplicate", func(m *CPUInputManifest) { m.Files[2] = m.Files[1] }},
		{"reordered", func(m *CPUInputManifest) { m.Files[1], m.Files[2] = m.Files[2], m.Files[1] }},
		{"agent-name", func(m *CPUInputManifest) { m.Files[0].Path = "bin/hermes-agent" }},
		{"path-alias", func(m *CPUInputManifest) { m.Files[1].Path = "blobs/../" + m.Files[1].Artifact.Digest }},
		{"size", func(m *CPUInputManifest) { m.Files[1].Artifact.Size++ }},
		{"digest", func(m *CPUInputManifest) { m.Files[1].Artifact.Digest = contracts.Hash([]byte("different bytes")) }},
		{"media", func(m *CPUInputManifest) { m.Files[1].Artifact.MediaType = "text/plain" }},
		{"agent-artifact", func(m *CPUInputManifest) { m.Files[0].Artifact = m.Files[1].Artifact }},
	} {
		t.Run(test.name, func(t *testing.T) {
			changed := original
			changed.Files = append([]CPUInputFile(nil), original.Files...)
			test.change(&changed)
			if err := changed.Validate(plan, spec.AgentArtifact); err == nil {
				t.Fatal("changed manifest accepted")
			}
		})
	}
	foreign := plan
	foreign.Bundle.Bundle.ExportRevision++
	foreign.Bundle.BundleDigest, err = contracts.Digest(foreign.Bundle.Bundle)
	if err != nil {
		t.Fatal(err)
	}
	if err = foreign.ValidateShape(); err != nil {
		t.Fatal("foreign fixture must itself be valid", err)
	}
	if err = original.Validate(foreign, spec.AgentArtifact); err == nil {
		t.Fatal("manifest rebound to another valid seal")
	}
	changedAgent := spec.AgentArtifact
	changedAgent.Size++
	if err = original.Validate(plan, changedAgent); err == nil {
		t.Fatal("manifest rebound to another agent")
	}
}

func TestCPUInputManifestRejectsNonCPUInvalidPlanAndAgent(t *testing.T) {
	plan, spec := nbFixture(t)
	invalid := plan
	invalid.Bundle.BundleDigest = contracts.Hash([]byte("not the sealed bundle"))
	if _, err := BuildCPUInputManifest(invalid, spec.AgentArtifact); err == nil {
		t.Fatal("invalid stage plan accepted")
	}
	native := plan
	native.Bundle.Bundle.KaggleCPU = nil
	native.Bundle.Bundle.RuntimeRefs = append([]contracts.FiniteRuntimeRef(nil), plan.Bundle.Bundle.RuntimeRefs...)
	for i := range native.Bundle.Bundle.RuntimeRefs {
		native.Bundle.Bundle.RuntimeRefs[i].GOOS = "darwin"
	}
	native.Bundle.BundleDigest, _ = contracts.Digest(native.Bundle.Bundle)
	if err := native.ValidateShape(); err != nil {
		t.Fatal("non-CPU fixture must have valid shape", err)
	}
	if _, err := BuildCPUInputManifest(native, spec.AgentArtifact); err == nil {
		t.Fatal("non-CPU stage accepted")
	}
	manifest, err := BuildCPUInputManifest(plan, spec.AgentArtifact)
	if err != nil {
		t.Fatal(err)
	}
	overapproved := plan
	overapproved.WorkersPerSession = plan.Bundle.Bundle.Members[0].Work.Budget.Approval.MaxAssignments + 1
	if err = overapproved.ValidateShape(); err != nil {
		t.Fatal("overapproved concurrency fixture must retain a valid envelope shape", err)
	}
	if _, err = BuildCPUInputManifest(overapproved, spec.AgentArtifact); err == nil {
		t.Fatal("manifest accepted concurrency above the original CPU approval")
	}
	if err = manifest.Validate(overapproved, spec.AgentArtifact); err == nil {
		t.Fatal("manifest validation bypassed original CPU concurrency approval")
	}
	for _, agent := range []contracts.Artifact{
		{Digest: "bad", Size: 1, MediaType: "application/octet-stream"},
		{Digest: spec.AgentArtifact.Digest, Size: -1, MediaType: spec.AgentArtifact.MediaType},
		{Digest: spec.AgentArtifact.Digest, Size: 1, MediaType: ""},
	} {
		if _, err := BuildCPUInputManifest(plan, agent); err == nil {
			t.Fatal("invalid agent artifact accepted", agent)
		}
	}
}

func TestCPUInputManifestTotalsCountPathCopiesAndCheckOverflow(t *testing.T) {
	plan, _ := nbFixture(t)
	agent := plan.Bundle.Bundle.Blobs[0] // Same bytes, but a separate required path.
	manifest, err := BuildCPUInputManifest(plan, agent)
	if err != nil {
		t.Fatal(err)
	}
	if err = manifest.Validate(plan, agent); err != nil {
		t.Fatal(err)
	}
	want := agent.Size
	for _, blob := range plan.Bundle.Bundle.Blobs {
		want += blob.Size
	}
	total, err := manifest.TotalBytes()
	if err != nil || total != want {
		t.Fatal("same-digest distinct path copy was omitted", total, want, err)
	}
	for _, test := range []struct {
		name  string
		sizes []int64
		want  int64
		fail  bool
	}{
		{"empty", nil, 0, false},
		{"zero", []int64{0}, 0, false},
		{"maximum", []int64{math.MaxInt64, 0}, math.MaxInt64, false},
		{"overflow", []int64{math.MaxInt64, 1}, 0, true},
		{"negative", []int64{-1}, 0, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var manifest CPUInputManifest
			for _, size := range test.sizes {
				manifest.Files = append(manifest.Files, CPUInputFile{Artifact: contracts.Artifact{Size: size}})
			}
			got, err := manifest.TotalBytes()
			if (err != nil) != test.fail || !test.fail && got != test.want {
				t.Fatal("logical checked total", got, err)
			}
		})
	}
}
