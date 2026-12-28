package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path"
	"sync"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/platform"
)

// The observer owns no process, enforcement, grant or retry rights. It is called
// only at existing boundaries, outside r.mu and outside the enforcement loop.
type finiteMemoryDiagnostics struct {
	mu         sync.Mutex
	out        *finiteOutput
	owner      *runner
	doc        contracts.MemoryDiagnostics
	baseline   platform.RuntimeMemorySample
	baselineAt time.Time
	// Populated only by this invocation's post-Cmd.Start hook, never by a file.
	started             map[string]int
	oomReset, killReset bool
	runtimeSample       func() (platform.RuntimeMemorySample, error)
	processSample       func(int, uint64) (platform.ProcessMemorySample, error)
	disabled            bool
	partial             bool
	err                 error
}

type memoryDiagnosticsFailure struct{ cause error }

func (e *memoryDiagnosticsFailure) Error() string { return "memory diagnostics infrastructure failure" }
func (e *memoryDiagnosticsFailure) Unwrap() error { return e.cause }
func memoryValue(value *int64) contracts.MemoryDiagnosticValue {
	if value == nil {
		return contracts.MemoryDiagnosticValue{State: "unavailable"}
	}
	copy := *value
	return contracts.MemoryDiagnosticValue{State: "known", Bytes: &copy}
}
func memoryCounter(before, current *int64) contracts.MemoryDiagnosticCounter {
	c := contracts.MemoryDiagnosticCounter{State: "unavailable"}
	if before != nil {
		value := *before
		c.Baseline = &value
	}
	if current != nil {
		value := *current
		c.Current = &value
	}
	if before == nil && current == nil {
		return c
	}
	if before == nil || current == nil {
		c.State = "partial"
		return c
	}
	if *current < *before {
		c.State = "reset"
		return c
	}
	c.State = "known"
	delta := *current - *before
	c.Delta = &delta
	return c
}
func unavailableMemoryRuntime() contracts.MemoryRuntimeDiagnostics {
	return contracts.MemoryRuntimeDiagnostics{ObservedAt: time.Now().UTC(), Scope: "unavailable", Ceiling: memoryValue(nil), Current: memoryValue(nil), OOM: memoryCounter(nil, nil), OOMKill: memoryCounter(nil, nil)}
}
func newFiniteMemoryDiagnostics(out *finiteOutput, owner *runner) *finiteMemoryDiagnostics {
	return newFiniteMemoryDiagnosticsWithReaders(out, owner, platform.ObserveRuntimeMemory, platform.ObserveProcessMemory)
}
func newFiniteMemoryDiagnosticsWithReaders(out *finiteOutput, owner *runner, runtimeSample func() (platform.RuntimeMemorySample, error), processSample func(int, uint64) (platform.ProcessMemorySample, error)) *finiteMemoryDiagnostics {
	b := out.envelope.Bundle
	m := &finiteMemoryDiagnostics{out: out, owner: owner, runtimeSample: runtimeSample, processSample: processSample, started: map[string]int{}}
	m.doc = contracts.MemoryDiagnostics{SchemaVersion: contracts.MemoryDiagnosticsVersion, OwnerID: b.KaggleCPU.OwnerID, BundleID: b.BundleID, BundleDigest: out.envelope.BundleDigest, ExportRevision: b.ExportRevision, SamplingMode: "boundary_only", ProcessScope: "owned_leader_only", State: "active", Runtime: unavailableMemoryRuntime()}
	for _, member := range b.Members {
		m.doc.Members = append(m.doc.Members, contracts.MemoryMemberDiagnostics{AssignmentDigest: member.AssignmentDigest, State: "not_started", LifetimePeak: memoryValue(nil), PeakSource: "unavailable"})
	}
	file, err := openRegular(out.fs, contracts.MemoryDiagnosticsPath)
	if err == nil {
		body, readErr := io.ReadAll(io.LimitReader(file, contracts.MaxMemoryDiagnosticsBytes+1))
		closeErr := file.Close()
		var retained contracts.MemoryDiagnostics
		decodeErr := contracts.Decode(bytes.NewReader(body), &retained)
		if len(body) > contracts.MaxMemoryDiagnosticsBytes {
			decodeErr = errors.New("memory diagnostic prefix exceeds bound")
		}
		if decodeErr == nil {
			decodeErr = retained.ValidateForEnvelope(out.envelope)
		}
		if readErr != nil || closeErr != nil || decodeErr != nil {
			m.fail(errors.Join(readErr, closeErr, decodeErr))
			return m
		}
		m.doc = retained
		m.partial = retained.State == "partial"
		m.baseline = platform.RuntimeMemorySample{ScopeID: retained.Runtime.ScopeID, OOM: retained.Runtime.OOM.Baseline, OOMKill: retained.Runtime.OOMKill.Baseline}
		if retained.Runtime.BaselineObservedAt != nil {
			m.baselineAt = *retained.Runtime.BaselineObservedAt
		}
		m.oomReset, m.killReset = retained.Runtime.OOM.State == "reset", retained.Runtime.OOMKill.State == "reset"
		// Retained PIDs are NOT handles and are never sampled/adopted on restart.
		for i := range m.doc.Members {
			if m.doc.Members[i].State == "interrupted" {
				m.partial = true
			}
			if m.doc.Members[i].State == "observed" || m.doc.Members[i].State == "unavailable" && m.doc.Members[i].PID != 0 {
				m.doc.Members[i].State = "interrupted"
				m.partial = true
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		m.fail(err)
		return m
	}
	m.doc.State = "active"
	if m.partial {
		m.doc.State = "partial"
	}
	m.observeRuntime()
	m.publish()
	return m
}
func (m *finiteMemoryDiagnostics) fail(err error) {
	if err == nil {
		return
	}
	m.err = errors.Join(m.err, err)
	m.disabled, m.partial = true, true
}
func (m *finiteMemoryDiagnostics) observeRuntime() {
	if m.disabled {
		return
	}
	sample, err := m.runtimeSample()
	if err != nil {
		m.fail(err)
		return
	}
	if sample.ScopeID == "" {
		m.doc.Runtime = unavailableMemoryRuntime()
		// Preserve a baseline through an unavailable observation/restart without
		// claiming a current value or starting a fresh zero-delta interval.
		if m.baseline.ScopeID != "" {
			m.doc.Runtime.ScopeID = m.baseline.ScopeID
			if !m.baselineAt.IsZero() {
				stamp := m.baselineAt
				m.doc.Runtime.BaselineObservedAt = &stamp
			}
			if !m.oomReset {
				m.doc.Runtime.OOM = memoryCounter(m.baseline.OOM, nil)
			}
			if !m.killReset {
				m.doc.Runtime.OOMKill = memoryCounter(m.baseline.OOMKill, nil)
			}
		}
		return
	}
	if m.baseline.ScopeID == "" {
		m.baseline = sample
		m.baselineAt = time.Now().UTC()
	}
	var beforeOOM, beforeKill *int64
	if sample.ScopeID == m.baseline.ScopeID {
		beforeOOM, beforeKill = m.baseline.OOM, m.baseline.OOMKill
	}
	if m.oomReset {
		beforeOOM = nil
	}
	if m.killReset {
		beforeKill = nil
	}
	oom, kills := memoryCounter(beforeOOM, sample.OOM), memoryCounter(beforeKill, sample.OOMKill)
	if oom.State == "reset" {
		m.oomReset = true
	}
	if kills.State == "reset" {
		m.killReset = true
	}
	m.doc.Runtime = contracts.MemoryRuntimeDiagnostics{ObservedAt: time.Now().UTC(), Scope: "limiting_cgroup_shared", ScopeID: sample.ScopeID, Ceiling: memoryValue(sample.CeilingBytes), Current: memoryValue(sample.CurrentBytes), OOM: oom, OOMKill: kills}
	if beforeOOM != nil || beforeKill != nil {
		stamp := m.baselineAt
		m.doc.Runtime.BaselineObservedAt = &stamp
	}
}

// Reserve both bounded copies atomically in the existing ledger. Failed
// prospective admission rolls back, adds no charge and never emits ResourceStop.
func (m *finiteMemoryDiagnostics) reserve() (bool, error) {
	o := m.out
	id := m.owner.j.Work.Assignment.AssignmentID // immutable original member.
	charges := make([]spoolCharge, 0, 2)
	var physicalNeed int64
	for _, name := range []string{contracts.MemoryDiagnosticsPath, "pending/" + contracts.Hash([]byte(contracts.MemoryDiagnosticsPath))} {
		key, err := o.ledgerKey(name)
		if err != nil {
			return false, err
		}
		// Existing pendingPhysical handles blob/work domains, not optional file/
		// publication metadata. Account these two exact destinations explicitly.
		materialized := int64(0)
		info, statErr := o.fs.Lstat(name)
		if statErr == nil {
			if !info.Mode().IsRegular() || info.Size() > contracts.MaxMemoryDiagnosticsBytes {
				return false, errors.New("invalid retained memory diagnostic destination")
			}
			materialized = info.Size()
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return false, statErr
		}
		physicalNeed += contracts.MaxMemoryDiagnosticsBytes - materialized
		charges = append(charges, spoolCharge{key: key, size: contracts.MaxMemoryDiagnosticsBytes})
	}
	manager := o.h.admission
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.failure != nil {
		return false, manager.failure
	}
	target, ok := manager.entries[id]
	if !ok {
		return false, errors.New("memory diagnostic owner lacks original admission")
	}
	var active, inputs []string
	for other, entry := range manager.entries {
		active = append(active, other)
		inputs = append(inputs, entry.inputKeys...)
	}
	err := manager.spool.reserve(o.ctx, id, charges, active, inputs, func(next spoolSnapshot) error {
		if next.OwnedBytes[id] > target.allocation.Resources.SpoolBytes {
			return errSpoolAdmissionWait
		}
		if next.PendingBytes > math.MaxInt64-physicalNeed {
			return errors.New("memory diagnostic pending bytes overflow")
		}
		next.PendingBytes += physicalNeed
		if o.publication != nil {
			available, err := o.publication.availableBytes()
			if err != nil {
				return err
			}
			if available < physicalNeed {
				return errSpoolAdmissionWait
			}
		}
		capacity, err := manager.capacity()
		if err != nil {
			return err
		}
		fits, err := manager.fitsCapacityLocked(id, capacity, next, true)
		if err != nil {
			return err
		}
		if !fits {
			return errSpoolAdmissionWait
		}
		return nil
	})
	if err == errSpoolAdmissionWait {
		return false, nil
	}
	return err == nil, err
}
func (m *finiteMemoryDiagnostics) publish() {
	if m.disabled {
		return
	}
	if m.doc.Sequence == math.MaxInt64 {
		m.fail(errors.New("memory diagnostic sequence exhausted"))
		return
	}
	m.doc.Sequence++
	m.doc.ObservedAt = time.Now().UTC()
	// Original envelope/retained-prefix binding is established once on entry.
	// Only this observer mutates the document; avoid rehashing the sealed batch
	// at every member boundary. Hooks independently bound the durable grant.
	if err := m.doc.Validate(); err != nil {
		m.fail(err)
		return
	}
	body, err := json.Marshal(m.doc)
	if err != nil {
		m.fail(err)
		return
	}
	m.out.mu.Lock()
	defer m.out.mu.Unlock()
	available, err := m.reserve()
	if err != nil {
		m.fail(err)
		return
	}
	if !available {
		m.disabled, m.partial = true, true
		return
	}
	if err = m.out.fs.MkdirAll(path.Dir(contracts.MemoryDiagnosticsPath), 0700); err != nil {
		m.fail(err)
		return
	}
	if err = m.out.write(m.owner, contracts.MemoryDiagnosticsPath, int64(len(body)), bytes.NewReader(body), contracts.Hash(body)); err != nil {
		m.fail(err)
	}
}
func (r *runner) memoryBoundary(pid int, phase string) {
	if r.finiteOutput == nil || r.finiteOutput.memory == nil {
		return
	}
	r.mu.Lock()
	assignment := *r.j.Work.Assignment
	grant := len(r.j.Started)
	r.mu.Unlock()
	digest, err := contracts.Digest(assignment)
	m := r.finiteOutput.memory
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		m.fail(err)
		return
	}
	if m.disabled {
		return
	}
	if grant > len(assignment.Units) {
		m.fail(errors.New("memory diagnostic grant exceeds original member"))
		return
	}
	for i := range m.doc.Members {
		member := &m.doc.Members[i]
		if member.AssignmentDigest != digest {
			continue
		}
		if phase == "start" {
			if member.PID != 0 || pid < 1 {
				m.fail(errors.New("memory diagnostics cannot adopt retained process"))
				return
			}
			m.started[digest] = pid
		} else if m.started[digest] != pid || pid < 1 {
			m.fail(errors.New("memory diagnostics lack this invocation's owned start"))
			return
		}
		sample, readErr := m.processSample(pid, member.StartTicks)
		if readErr != nil {
			m.fail(readErr)
			return
		}
		member.PID = pid
		observation := contracts.MemoryProcessObservation{ObservedAt: time.Now().UTC(), GrantIndex: grant, Phase: phase, RSS: memoryValue(nil), HighWater: memoryValue(nil)}
		member.State = "unavailable"
		if sample.IdentityKnown {
			member.StartTicks = sample.StartTicks
			member.State = "observed"
			observation.RSS, observation.HighWater = memoryValue(sample.RSSBytes), memoryValue(sample.HighWaterBytes)
			if sample.HighWaterBytes != nil && (member.LifetimePeak.Bytes == nil || *sample.HighWaterBytes > *member.LifetimePeak.Bytes) {
				member.LifetimePeak, member.PeakSource = memoryValue(sample.HighWaterBytes), "proc_vm_hwm"
			}
		}
		member.Latest = &observation
		if observation.RSS.Bytes != nil && (member.SampledPeak == nil || *observation.RSS.Bytes > *member.SampledPeak.RSS.Bytes) {
			peak := observation
			member.SampledPeak = &peak
		}
		m.observeRuntime()
		m.publish()
		return
	}
	m.fail(errors.New("memory diagnostic member outside original bundle"))
}
func (r *runner) memoryExit(pid int, exitObserved bool) {
	if r.finiteOutput == nil || r.finiteOutput.memory == nil {
		return
	}
	r.mu.Lock()
	assignment := *r.j.Work.Assignment
	grant := len(r.j.Started)
	r.mu.Unlock()
	digest, err := contracts.Digest(assignment)
	m := r.finiteOutput.memory
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		m.fail(err)
		return
	}
	if m.disabled {
		return
	}
	for i := range m.doc.Members {
		member := &m.doc.Members[i]
		if member.AssignmentDigest != digest {
			continue
		}
		if m.started[digest] != pid || pid < 1 || grant > len(assignment.Units) {
			m.fail(errors.New("memory diagnostics cannot adopt retained exit"))
			return
		}
		delete(m.started, digest)
		member.PID = pid
		member.Latest = &contracts.MemoryProcessObservation{ObservedAt: time.Now().UTC(), GrantIndex: grant, Phase: "exit", RSS: memoryValue(nil), HighWater: memoryValue(nil)}
		member.State = "interrupted"
		if exitObserved {
			member.State = "exited"
		} else {
			m.partial = true
		}
		// No proc lookup after Wait, no wait4 descendant-accounting peak guess.
		m.observeRuntime()
		m.publish()
		return
	}
	m.fail(errors.New("memory diagnostic exit outside original bundle"))
}
func (m *finiteMemoryDiagnostics) finish() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.disabled {
		m.doc.State = "finished"
		if m.partial {
			m.doc.State = "partial"
		}
		m.observeRuntime()
		m.publish()
	}
	if m.err != nil {
		return &memoryDiagnosticsFailure{cause: m.err}
	}
	return nil
}
