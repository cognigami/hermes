package agent

import (
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/platform"
	"math"
	"os"
	"path/filepath"
	"runtime"
)

// admissionCapacity is a local admission view, not a HostObservation. Native
// observation and explicitly provisioned session rights have separate sources.
type admissionCapacity struct {
	Resources           contracts.ResourceVector
	AvailableSpoolBytes int64
	HardTreeMemory      string
}

func (m *admission) capacity() (admissionCapacity, error) {
	if m.kaggleCPU != nil {
		if e := m.kaggleCPU.Validate(); e != nil {
			return admissionCapacity{}, e
		}
		available, e := kaggleFilesystemAvailable(m.root)
		if e != nil {
			return admissionCapacity{}, e
		}
		return admissionCapacity{Resources: m.kaggleCPU.Capacity, AvailableSpoolBytes: available, HardTreeMemory: "unknown"}, nil
	}
	observation, e := m.observeResources()
	if e != nil {
		return admissionCapacity{}, e
	}
	return admissionCapacity{Resources: observation.Resources, AvailableSpoolBytes: observation.AvailableSpoolBytes, HardTreeMemory: observation.HardTreeMemory}, nil
}
func kaggleAvailableBytes(blocks, blockSize uint64) (int64, error) {
	if blockSize == 0 || blocks > math.MaxInt64/blockSize {
		return 0, errors.New("invalid or overflowing Kaggle filesystem free space")
	}
	return int64(blocks * blockSize), nil
}
func validateKaggleLocalApproval(b contracts.FiniteBundle, approved *contracts.KaggleCPUProfile) error {
	if b.KaggleCPU == nil {
		if approved != nil {
			return errors.New("Kaggle approval cannot change registered native bundle mode")
		}
		return nil
	}
	if approved == nil {
		return errors.New("Kaggle CPU session lacks local upfront profile approval")
	}
	if e := approved.Validate(); e != nil {
		return e
	}
	sealed, e := contracts.Digest(b.KaggleCPU.Profile)
	if e != nil {
		return e
	}
	local, e := contracts.Digest(*approved)
	if e != nil {
		return e
	}
	if sealed != local {
		return errors.New("sealed Kaggle CPU profile differs from local upfront approval")
	}
	return b.KaggleCPU.ValidateForBundle(b)
}
func (r *runner) checkKaggleCPUEnvironment(ctx context.Context) error {
	profile := r.admission.kaggleCPU
	if profile == nil || r.finiteRuntime == nil {
		return errors.New("missing provisioned Kaggle runtime/profile authority")
	}
	build := platform.Current()
	ref := r.finiteRuntime.Reference
	if build.GOOS != "linux" || build.GOARCH != profile.GOARCH || build.ISABaseline != profile.ISABaseline || ref.GOOS != "linux" || ref.GOARCH != profile.GOARCH || ref.ISABaseline != profile.ISABaseline {
		return errors.New("Kaggle CPU local runtime target/ISA mismatch")
	}
	if runtime.NumCPU() < 4 {
		return errors.New("local CPU visibility contradicts provisioned four-core Kaggle profile")
	}
	for _, unit := range r.j.Work.Units {
		if !contracts.SupportsCapabilities(unit.RequiredCapabilities, "linux", profile.GOARCH, "unknown", r.j.Work.Assignment.Allocation) {
			return errors.New("unqualified required Kaggle CPU capability")
		}
	}
	if e := verifyFiniteRuntimeFile(ctx, r.cfg.RuntimeArgv[0], ref.Executable); e != nil {
		return e
	}
	for _, artifact := range ref.Support {
		path, ok := r.finiteRuntime.SupportPaths[artifact.Digest]
		if !ok {
			return errors.New("Kaggle runtime support lacks local binding")
		}
		if e := verifyFiniteRuntimeFile(ctx, path, artifact); e != nil {
			return e
		}
	}
	_, e := r.admission.capacity()
	return e
}

type kaggleFixedSession struct {
	SchemaVersion            int    `json:"schema_version"`
	OwnerID                  string `json:"owner_id"`
	BundleID                 string `json:"bundle_id"`
	BundleDigest             string `json:"bundle_digest"`
	ProfileDigest            string `json:"profile_digest"`
	PublicationRoot          string `json:"publication_root,omitempty"`
	PublicationDevice        uint64 `json:"publication_device,omitempty"`
	PublicationInode         uint64 `json:"publication_inode,omitempty"`
	PublicationGuardDevice   uint64 `json:"publication_guard_device,omitempty"`
	PublicationGuardInode    uint64 `json:"publication_guard_inode,omitempty"`
	MemoryDiagnosticsVersion int    `json:"memory_diagnostics_version,omitempty"`
}

// This one local session/bundle binding prevents refill after archival. It is
// neither a registry nor a distributed fence against copying a provisioned root.
func kaggleFixedBinding(envelope contracts.FiniteBundleEnvelope, publication *finitePublication) (kaggleFixedSession, error) {
	return kaggleFixedBindingWithMemoryVersion(envelope, publication, 0)
}
func kaggleFixedBindingWithMemoryVersion(envelope contracts.FiniteBundleEnvelope, publication *finitePublication, version int) (kaggleFixedSession, error) {
	if version != 0 && version != contracts.MemoryDiagnosticsVersion {
		return kaggleFixedSession{}, errors.New("unsupported memory diagnostics version")
	}
	session := envelope.Bundle.KaggleCPU
	if session == nil {
		return kaggleFixedSession{}, errors.New("missing fixed Kaggle session")
	}
	digest, e := contracts.Digest(session.Profile)
	if e != nil {
		return kaggleFixedSession{}, e
	}
	binding := kaggleFixedSession{SchemaVersion: 1, OwnerID: session.OwnerID, BundleID: envelope.Bundle.BundleID, BundleDigest: envelope.BundleDigest, ProfileDigest: digest, MemoryDiagnosticsVersion: version}
	if publication != nil {
		binding.PublicationRoot = publication.path
		binding.PublicationDevice = publication.device
		binding.PublicationInode = publication.inode
		binding.PublicationGuardDevice = publication.guardDevice
		binding.PublicationGuardInode = publication.guardInode
	}
	return binding, nil
}
func (h *host) bindKaggleFixedSession(envelope contracts.FiniteBundleEnvelope, publications ...*finitePublication) error {
	if envelope.Bundle.KaggleCPU == nil {
		return nil
	}
	var publication *finitePublication
	if len(publications) > 0 {
		publication = publications[0]
	}
	return h.bindKaggleFixedSessionWithMemoryVersion(envelope, publication, 0)
}
func (h *host) bindKaggleFixedSessionWithMemoryVersion(envelope contracts.FiniteBundleEnvelope, publication *finitePublication, version int) error {
	expected, e := kaggleFixedBindingWithMemoryVersion(envelope, publication, version)
	if e != nil {
		return e
	}
	const name = "kaggle-cpu-session.json"
	file, e := openRegular(h.spool.fs, name)
	if e == nil {
		var prior kaggleFixedSession
		e = contracts.Decode(file, &prior)
		file.Close()
		if e != nil {
			return e
		}
		if prior != expected {
			return errors.New("fixed Kaggle session cannot refill or replace its sealed batch")
		}
		return h.spool.TrackFile(envelope.Bundle.Members[0].Work.Assignment.AssignmentID, filepath.Join(h.cfg.Root, name))
	}
	if !errors.Is(e, os.ErrNotExist) {
		return e
	}
	if len(h.active) != 0 || h.inventory.Revision != 0 {
		return errors.New("used root lacks original fixed Kaggle session binding")
	}
	data, e := json.Marshal(expected)
	if e != nil {
		return e
	}
	owner := envelope.Bundle.Members[0].Work.Assignment.AssignmentID
	if e = h.spool.record(context.Background(), spoolKey(name), int64(len(data)), owner, false); e != nil {
		return e
	}
	available, e := kaggleFilesystemAvailable(h.cfg.Root)
	if e != nil {
		return e
	}
	if available < int64(len(data)) {
		return errors.New("insufficient free space for fixed Kaggle session binding")
	}
	if e = durable(filepath.Join(h.cfg.Root, name), expected); e != nil {
		return e
	}
	return h.spool.TrackFile(owner, filepath.Join(h.cfg.Root, name))
}
