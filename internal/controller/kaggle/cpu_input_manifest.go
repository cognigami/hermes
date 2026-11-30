package kaggle

import (
	"errors"
	"sort"

	"hermes/internal/contracts"
)

type CPUInputFile struct {
	Path     string             `json:"path"`
	Artifact contracts.Artifact `json:"artifact"`
}

type CPUInputManifest struct {
	SchemaVersion int            `json:"schema_version"`
	BundleDigest  string         `json:"bundle_digest"`
	Files         []CPUInputFile `json:"files"`
}

// BuildCPUInputManifest describes the original sealed input paths. It neither
// reads bytes nor approves catalog membership, executable code or upload rights.
func BuildCPUInputManifest(plan StagePlan, agent contracts.Artifact) (CPUInputManifest, error) {
	if err := ValidateCPUStagePlan(plan); err != nil {
		return CPUInputManifest{}, err
	}
	if err := agent.Validate(); err != nil {
		return CPUInputManifest{}, err
	}
	blobs := append([]contracts.Artifact(nil), plan.Bundle.Bundle.Blobs...)
	sort.Slice(blobs, func(i, j int) bool { return blobs[i].Digest < blobs[j].Digest })
	files := make([]CPUInputFile, 1, len(blobs)+1)
	files[0] = CPUInputFile{Path: "hermes-agent", Artifact: agent}
	for _, blob := range blobs {
		files = append(files, CPUInputFile{Path: "blobs/" + blob.Digest, Artifact: blob})
	}
	return CPUInputManifest{SchemaVersion: contracts.Version, BundleDigest: plan.Bundle.BundleDigest, Files: files}, nil
}

// Validate uses the builder as the single path, order and binding rule.
func (m CPUInputManifest) Validate(plan StagePlan, agent contracts.Artifact) error {
	expected, err := BuildCPUInputManifest(plan, agent)
	if err != nil {
		return err
	}
	if m.SchemaVersion != expected.SchemaVersion || m.BundleDigest != expected.BundleDigest || len(m.Files) != len(expected.Files) {
		return errors.New("input manifest differs from original CPU stage plan")
	}
	for i, file := range m.Files {
		if file != expected.Files[i] {
			return errors.New("input manifest path or artifact binding changed")
		}
	}
	return nil
}

// TotalBytes is a logical byte sum, not resource admission. Validated manifests
// have distinct paths; identical digests at different paths still count twice.
func (m CPUInputManifest) TotalBytes() (int64, error) {
	var total contracts.ResourceVector
	for _, file := range m.Files {
		next, err := total.Add(contracts.ResourceVector{SpoolBytes: file.Artifact.Size})
		if err != nil {
			return 0, err
		}
		total = next
	}
	return total.SpoolBytes, nil
}
