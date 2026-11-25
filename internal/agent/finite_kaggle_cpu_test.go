package agent

import (
	"bytes"
	"context"
	"hermes/internal/contracts"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func kaggleAgentFixture(t *testing.T) (FiniteConfig, contracts.FiniteBundleEnvelope) {
	t.Helper()
	cfg, envelope := finiteAgentFixture(t, 1)
	profile := contracts.KaggleCPUProfile{SchemaVersion: 1, ID: "provisioned-cpu", Revision: 1, Capacity: contracts.ResourceVector{CPUMilli: 4000, MemoryBytes: 1 << 30, SpoolBytes: 128 << 20}, GOARCH: "amd64", ISABaseline: "v1", MaxSessionSeconds: 600}
	envelope.Bundle.KaggleCPU = &contracts.KaggleCPUSession{Profile: profile, OwnerID: "group-owner", IssuedAt: envelope.Bundle.Members[0].Work.Assignment.StopNewUnitsAt.Add(-time.Minute)}
	envelope.Bundle.RuntimeRefs[0].GOOS = "linux"
	cfg.Runtimes[0].Reference = envelope.Bundle.RuntimeRefs[0]
	cfg.KaggleCPUProfile = &profile
	envelope.BundleDigest, _ = contracts.Digest(envelope.Bundle)
	return cfg, envelope
}
func TestKaggleCPURequiresExactUpfrontApprovalWithoutNativeFallback(t *testing.T) {
	cfg, envelope := kaggleAgentFixture(t)
	if e := envelope.Validate(); e != nil {
		t.Fatal(e)
	}
	if e := validateKaggleLocalApproval(envelope.Bundle, cfg.KaggleCPUProfile); e != nil {
		t.Fatal(e)
	}
	if validateKaggleLocalApproval(envelope.Bundle, nil) == nil {
		t.Fatal("missing approval became observed entitlement")
	}
	changed := *cfg.KaggleCPUProfile
	changed.Revision++
	if validateKaggleLocalApproval(envelope.Bundle, &changed) == nil {
		t.Fatal("different approved snapshot matched sealed profile")
	}
	envelope.Bundle.KaggleCPU = nil
	if validateKaggleLocalApproval(envelope.Bundle, cfg.KaggleCPUProfile) == nil {
		t.Fatal("profile flag changed native authority mode")
	}
}
func TestKaggleCPUClockCannotStretchOriginalFiniteWindow(t *testing.T) {
	cfg, envelope := kaggleAgentFixture(t)
	issued := time.Now().Add(24 * time.Hour)
	envelope.Bundle.KaggleCPU.IssuedAt = issued
	a := envelope.Bundle.Members[0].Work.Assignment
	a.StopNewUnitsAt = issued.Add(time.Minute)
	a.TerminateAt = issued.Add(2 * time.Minute)
	a.HandoffDeadline = issued.Add(3 * time.Minute)
	envelope.Bundle.Members[0].AssignmentDigest, _ = contracts.Digest(*a)
	envelope.BundleDigest, _ = contracts.Digest(envelope.Bundle)
	e := RunFinite(context.Background(), cfg, envelope)
	if e == nil || !strings.Contains(e.Error(), "precedes original") {
		t.Fatal("future issuance stretched provisioned duration", e)
	}
	if _, e = os.Stat(filepath.Join(cfg.Config.Root, "identity.json")); !os.IsNotExist(e) {
		t.Fatal("invalid clock began local execution state", e)
	}
}

func TestKaggleCPUSDKNeverPretendsDarwinIsLinux(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("native Darwin negative target check")
	}
	cfg, envelope := kaggleAgentFixture(t)
	if RunFinite(context.Background(), cfg, envelope) == nil {
		t.Fatal("Linux batch was executed under native Darwin mode")
	}
	if _, e := os.Stat(filepath.Join(cfg.Config.Root, "identity.json")); !os.IsNotExist(e) {
		t.Fatal("target mismatch mutated host before admission", e)
	}
}
func TestKaggleAdmissionUsesProvisionedAuthorityAndActualFreeSpaceNotObserver(t *testing.T) {
	h, r, _ := finiteOutputFixture(t)
	cfg, _ := kaggleAgentFixture(t)
	profile := *cfg.KaggleCPUProfile
	h.admission.kaggleCPU = &profile
	h.admission.observe = func(string) (contracts.HostObservation, error) {
		t.Fatal("provisioned profile consulted global cgroup/native inventory")
		return contracts.HostObservation{}, nil
	}
	capacity, e := h.admission.capacity()
	if e != nil || capacity.Resources != profile.Capacity || capacity.HardTreeMemory != "unknown" || capacity.AvailableSpoolBytes < 0 {
		t.Fatal("profile became measurement or hard quota", capacity, e)
	}
	id := r.j.Work.Assignment.AssignmentID
	if ok, e := h.admission.try(id); e != nil || !ok {
		t.Fatal("explicit profile rights with actual disk denied", ok, e)
	}
	entry := h.admission.entries[id]
	original := entry
	entry.issued.Approval.Limits.MemoryBytes = entry.issued.Approval.Baseline.MemoryBytes
	h.admission.entries[id] = entry
	if ok, e := h.admission.try(id); e != nil || ok {
		t.Fatal("environment capacity inflated issued approval", ok, e)
	}
	entry = original
	entry.allocation.RequiresHardTreeMemory = true
	h.admission.entries[id] = entry
	if ok, e := h.admission.try(id); e != nil || ok {
		t.Fatal("provisioned RAM claimed qualified hard enforcement", ok, e)
	}
}
func TestKaggleOutputUsesSameProvisionedCapacityAndRetainsCopyIntents(t *testing.T) {
	h, r, out := finiteOutputFixture(t)
	cfg, _ := kaggleAgentFixture(t)
	profile := *cfg.KaggleCPUProfile
	h.admission.kaggleCPU = &profile
	h.admission.observe = func(string) (contracts.HostObservation, error) {
		t.Fatal("profile output fell back to cgroup/native resource inventory")
		return contracts.HostObservation{}, nil
	}
	payload := []byte("finite retained bytes")
	digest := contracts.Hash(payload)
	if e := out.write(r, "blobs/"+digest, int64(len(payload)), bytes.NewReader(payload), digest); e != nil {
		t.Fatal(e)
	}
	var charged int64
	if e := h.spool.db.QueryRow("SELECT size FROM spool_files WHERE key=?", spoolKey(filepath.Join(out.relative, "blobs", digest))).Scan(&charged); e != nil || charged != int64(len(payload)) {
		t.Fatal("profile output bypassed actual retained-copy accounting", charged, e)
	}
	profile.Capacity.SpoolBytes = 1
	other := contracts.Hash([]byte("other"))
	if out.write(r, "blobs/"+other, 5, bytes.NewReader([]byte("other")), other) == nil {
		t.Fatal("profile output ignored provisioned capacity")
	}
	if _, e := out.fs.Stat("blobs/" + other); !os.IsNotExist(e) {
		t.Fatal("denied profile output exposed bytes", e)
	}
	if e := h.spool.db.QueryRow("SELECT size FROM spool_files WHERE key=?", spoolKey(filepath.Join(out.relative, "blobs", other))).Scan(&charged); e != nil || charged != 5 {
		t.Fatal("failed profile-copy intent lost charge", charged, e)
	}
}

func TestKaggleLightFreeSpaceArithmetic(t *testing.T) {
	for _, input := range []struct{ blocks, size uint64 }{{1, 0}, {math.MaxUint64, 4096}, {1, math.MaxUint64}} {
		if _, e := kaggleAvailableBytes(input.blocks, input.size); e == nil {
			t.Fatal("overflowing/invalid free bytes accepted", input)
		}
	}
	if free, e := kaggleAvailableBytes(0, 4096); e != nil || free != 0 {
		t.Fatal("full disk fabricated capacity", free, e)
	}
	if free, e := kaggleAvailableBytes(5, 4096); e != nil || free != 20480 {
		t.Fatal(free, e)
	}
	if _, e := kaggleFilesystemAvailable(filepath.Join(t.TempDir(), "missing")); e == nil {
		t.Fatal("missing actual root accepted")
	}
}
func TestKaggleOneFixedBundlePersistsAfterArchiveWithoutRefill(t *testing.T) {
	cfg, envelope := kaggleAgentFixture(t)
	h, e := openHost(cfg.Config)
	if e != nil {
		t.Fatal(e)
	}
	defer h.Close()
	if e = h.initializeLocalSpool(); e != nil {
		t.Fatal(e)
	}
	if e = h.installBudget(*envelope.Bundle.Members[0].Work.Budget); e != nil {
		t.Fatal(e)
	}
	before, e := h.spool.Snapshot(nil)
	if e != nil {
		t.Fatal(e)
	}
	if e = h.bindKaggleFixedSession(envelope); e != nil {
		t.Fatal(e)
	}
	after, e := h.spool.Snapshot(nil)
	if e != nil || after.TotalBytes <= before.TotalBytes {
		t.Fatal("fixed session metadata was not charged", e)
	}
	if e = h.bindKaggleFixedSession(envelope); e != nil {
		t.Fatal(e)
	}
	repeat, e := h.spool.Snapshot(nil)
	if e != nil || repeat.TotalBytes != after.TotalBytes || repeat.Revision != after.Revision {
		t.Fatal("same fixed batch marker changed on replay", e)
	}
	r, e := h.receive(envelope.Bundle.Members[0].Work)
	if e != nil {
		t.Fatal(e)
	}
	r.j.Finite = &finiteJournal{BundleID: envelope.Bundle.BundleID, BundleDigest: envelope.BundleDigest, ExportRevision: envelope.Bundle.ExportRevision}
	r.j.ReconcileRevision = 1
	r.j.Quiescent = true
	r.j.FinalSent = true
	if e = r.save(); e != nil {
		t.Fatal(e)
	}
	if e = h.retire(r); e != nil {
		t.Fatal(e)
	}
	if e = h.bindKaggleFixedSession(envelope); e != nil {
		t.Fatal("same completed batch lost fixed identity", e)
	}
	different := envelope
	different.Bundle.BundleID = "refill-batch"
	different.BundleDigest, _ = contracts.Digest(different.Bundle)
	if h.bindKaggleFixedSession(different) == nil {
		t.Fatal("archive allowed live-session refill")
	}
	if e = os.Remove(filepath.Join(h.cfg.Root, "kaggle-cpu-session.json")); e != nil {
		t.Fatal(e)
	}
	if h.bindKaggleFixedSession(envelope) == nil {
		t.Fatal("used session without original marker was adopted")
	}
}
