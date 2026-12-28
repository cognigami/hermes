package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/platform"
)

func memoryFixtureRuntime() (platform.RuntimeMemorySample, error) {
	limit, current, oom, kills := int64(1<<30), int64(20<<20), int64(4), int64(2)
	return platform.RuntimeMemorySample{ScopeID: contracts.Hash([]byte("synthetic shared scope")), CeilingBytes: &limit, CurrentBytes: &current, OOM: &oom, OOMKill: &kills}, nil
}
func readMemoryFixture(t *testing.T, f *compactFixture) contracts.MemoryDiagnostics {
	t.Helper()
	file, err := openRegular(f.o.fs, contracts.MemoryDiagnosticsPath)
	if err != nil {
		t.Fatal(err)
	}
	var doc contracts.MemoryDiagnostics
	decodeErr := contracts.Decode(io.LimitReader(file, contracts.MaxMemoryDiagnosticsBytes+1), &doc)
	closeErr := file.Close()
	if err = errors.Join(decodeErr, closeErr, doc.ValidateForEnvelope(f.envelope)); err != nil {
		t.Fatal(err)
	}
	return doc
}
func TestFiniteMemoryDiagnosticsBoundaryPrefixAndNoPIDAdoption(t *testing.T) {
	f := newCompactFixture(t)
	f.r.finiteOutput = f.o
	f.o.memoryDiagnosticsVersion = contracts.MemoryDiagnosticsVersion
	var expected uint64
	process := func(pid int, start uint64) (platform.ProcessMemorySample, error) {
		if !f.r.mu.TryLock() {
			t.Fatal("diagnostic IO held grant/journal lock")
		}
		f.r.mu.Unlock()
		if pid != 42 || start != expected {
			t.Fatal("diagnostic did not preserve owned identity", pid, start)
		}
		expected = 123
		rss, high := int64(4096), int64(8192)
		return platform.ProcessMemorySample{IdentityKnown: true, StartTicks: 123, RSSBytes: &rss, HighWaterBytes: &high}, nil
	}
	f.o.memory = newFiniteMemoryDiagnosticsWithReaders(f.o, f.r, memoryFixtureRuntime, process)
	initial := readMemoryFixture(t, f)
	before, _ := json.Marshal(f.r.j)
	f.r.memoryBoundary(42, "start")
	observed := readMemoryFixture(t, f)
	if observed.Sequence <= initial.Sequence || observed.Members[0].LifetimePeak.Bytes == nil || *observed.Members[0].LifetimePeak.Bytes != 8192 || observed.Members[0].PeakSource != "proc_vm_hwm" {
		t.Fatal("boundary high-water/prefix not retained")
	}
	f.r.memoryExit(42, true)
	terminal := readMemoryFixture(t, f)
	if terminal.Members[0].State != "exited" || terminal.Members[0].Latest.RSS.Bytes != nil || *terminal.Members[0].LifetimePeak.Bytes != 8192 {
		t.Fatal("exit invented a sample or erased observed peak")
	}
	after, _ := json.Marshal(f.r.j)
	if !bytes.Equal(before, after) || f.r.j.ResourceStop != nil {
		t.Fatal("diagnostic changed original journal/scientific rights")
	}
	if err := f.o.memory.finish(); err != nil {
		t.Fatal(err)
	}
	finished := readMemoryFixture(t, f)
	if finished.State != "finished" || finished.Sequence <= terminal.Sequence {
		t.Fatal("producer completion was not monotone")
	}
	// A different still-observed retained prefix is descriptive only on restart.
	crash := newCompactFixture(t)
	crash.r.finiteOutput = crash.o
	crash.o.memory = newFiniteMemoryDiagnosticsWithReaders(crash.o, crash.r, memoryFixtureRuntime, func(int, uint64) (platform.ProcessMemorySample, error) {
		rss, high := int64(4096), int64(8192)
		return platform.ProcessMemorySample{IdentityKnown: true, StartTicks: 123, RSSBytes: &rss, HighWaterBytes: &high}, nil
	})
	crash.r.memoryBoundary(42, "start")
	active := readMemoryFixture(t, crash)
	crash.o.memory = newFiniteMemoryDiagnosticsWithReaders(crash.o, crash.r, memoryFixtureRuntime, func(int, uint64) (platform.ProcessMemorySample, error) {
		t.Fatal("retained PID was adopted")
		return platform.ProcessMemorySample{}, nil
	})
	restarted := readMemoryFixture(t, crash)
	if restarted.Sequence <= active.Sequence || restarted.Members[0].State != "interrupted" || *restarted.Members[0].LifetimePeak.Bytes != 8192 {
		t.Fatal("restart erased prefix or invented live ownership")
	}
	if err := crash.o.memory.finish(); err != nil {
		t.Fatal(err)
	}
	if readMemoryFixture(t, crash).State != "partial" {
		t.Fatal("interrupted observations became complete")
	}
}
func TestFiniteMemoryDiagnosticsInsufficientHeadroomDoesNotChargeOrStop(t *testing.T) {
	f := newCompactFixture(t)
	id := f.r.j.Work.Assignment.AssignmentID
	f.h.admission.mu.Lock()
	entry := f.h.admission.entries[id]
	entry.allocation.Resources.SpoolBytes = 1
	f.h.admission.entries[id] = entry
	f.h.admission.mu.Unlock()
	before, err := f.h.spool.Snapshot([]string{id})
	if err != nil {
		t.Fatal(err)
	}
	m := newFiniteMemoryDiagnosticsWithReaders(f.o, f.r, memoryFixtureRuntime, func(int, uint64) (platform.ProcessMemorySample, error) {
		t.Fatal("no headroom should disable diagnostics")
		return platform.ProcessMemorySample{}, nil
	})
	after, err := f.h.spool.Snapshot([]string{id})
	if err != nil || after.TotalBytes != before.TotalBytes || after.PendingBytes != before.PendingBytes || f.r.j.ResourceStop != nil || !m.disabled || m.finish() != nil {
		t.Fatal("optional shortfall changed accounting/rights", err)
	}
	if _, err := f.o.fs.Stat(contracts.MemoryDiagnosticsPath); !os.IsNotExist(err) {
		t.Fatal("unadmitted diagnostic file was emitted", err)
	}
}
func TestFiniteMemoryDiagnosticsIndependentFailuresDeferredThroughFinal(t *testing.T) {
	f := newCompactFixture(t)
	local := errors.New("PRIVATE independent fixture close cause")
	m := newFiniteMemoryDiagnosticsWithReaders(f.o, f.r, func() (platform.RuntimeMemorySample, error) {
		return platform.RuntimeMemorySample{}, errors.Join(io.ErrUnexpectedEOF, local)
	}, func(int, uint64) (platform.ProcessMemorySample, error) {
		t.Fatal("failed observer retried proc IO")
		return platform.ProcessMemorySample{}, nil
	})
	if !m.disabled {
		t.Fatal("failed observer remained active")
	}
	if err := f.o.final(f.r); err != nil {
		t.Fatal("diagnostic failure prevented ordinary final publication", err)
	}
	err := m.finish()
	if !errors.Is(err, local) || !errors.Is(err, io.ErrUnexpectedEOF) || strings.Contains(err.Error(), "PRIVATE") || f.r.j.ResourceStop != nil {
		t.Fatal("diagnostic failure lost provenance or became OOM", err)
	}
}
func TestFiniteMemoryDiagnosticsCounterScopeAndReset(t *testing.T) {
	before, current := int64(8), int64(3)
	counter := memoryCounter(&before, &current)
	if counter.State != "reset" || counter.Delta != nil {
		t.Fatal("counter reset became zero or underflow delta")
	}
	counter = memoryCounter(nil, &current)
	if counter.State != "partial" || counter.Delta != nil {
		t.Fatal("missing baseline became zero delta")
	}
	f := newCompactFixture(t)
	m := newFiniteMemoryDiagnosticsWithReaders(f.o, f.r, memoryFixtureRuntime, func(int, uint64) (platform.ProcessMemorySample, error) { return platform.ProcessMemorySample{}, nil })
	m.runtimeSample = func() (platform.RuntimeMemorySample, error) {
		sample, _ := memoryFixtureRuntime()
		sample.ScopeID = contracts.Hash([]byte("different scope"))
		return sample, nil
	}
	m.observeRuntime()
	if m.doc.Runtime.OOM.State != "partial" || m.doc.Runtime.OOM.Delta != nil {
		t.Fatal("different group reused original counter baseline")
	}
	m.runtimeSample = func() (platform.RuntimeMemorySample, error) {
		sample, _ := memoryFixtureRuntime()
		v := int64(1)
		sample.OOM = &v
		return sample, nil
	}
	m.observeRuntime()
	if m.doc.Runtime.OOM.State != "reset" {
		t.Fatal("counter decrease was not explicit")
	}
	m.runtimeSample = func() (platform.RuntimeMemorySample, error) {
		sample, _ := memoryFixtureRuntime()
		v := int64(100)
		sample.OOM = &v
		return sample, nil
	}
	m.observeRuntime()
	if m.doc.Runtime.OOM.State != "partial" || m.doc.Runtime.OOM.Delta != nil {
		t.Fatal("a reset counter later regained invented continuity")
	}
}
func TestFiniteMemoryDiagnosticsUnavailableRestartRetainsCounterBaseline(t *testing.T) {
	f := newCompactFixture(t)
	m := newFiniteMemoryDiagnosticsWithReaders(f.o, f.r, memoryFixtureRuntime, func(int, uint64) (platform.ProcessMemorySample, error) { return platform.ProcessMemorySample{}, nil })
	m.runtimeSample = func() (platform.RuntimeMemorySample, error) { return platform.RuntimeMemorySample{}, nil }
	m.observeRuntime()
	m.publish()
	unknown := readMemoryFixture(t, f)
	if unknown.Runtime.Scope != "unavailable" || unknown.Runtime.OOM.State != "partial" || unknown.Runtime.OOM.Baseline == nil || unknown.Runtime.OOM.Current != nil {
		t.Fatal("unavailable sample erased the original interval")
	}
	resumed := newFiniteMemoryDiagnosticsWithReaders(f.o, f.r, func() (platform.RuntimeMemorySample, error) {
		sample, _ := memoryFixtureRuntime()
		v := int64(6)
		sample.OOM = &v
		return sample, nil
	}, func(int, uint64) (platform.ProcessMemorySample, error) {
		t.Fatal("restart adopted a PID")
		return platform.ProcessMemorySample{}, nil
	})
	if resumed.err != nil {
		t.Fatal(resumed.err)
	}
	known := readMemoryFixture(t, f)
	if known.Runtime.OOM.Delta == nil || *known.Runtime.OOM.Delta != 2 {
		t.Fatal("restart invented a fresh zero-delta baseline")
	}
}
func TestFiniteMemoryDiagnosticsPublicationFailurePreservesExactPrefix(t *testing.T) {
	f := newCompactFixture(t)
	m := newFiniteMemoryDiagnosticsWithReaders(f.o, f.r, memoryFixtureRuntime, func(int, uint64) (platform.ProcessMemorySample, error) { return platform.ProcessMemorySample{}, nil })
	before := readMemoryFixture(t, f)
	cause := errors.New("independent synthetic publication failure")
	f.p.testAvailable = func(string) (int64, error) { return 0, cause }
	m.publish()
	after := readMemoryFixture(t, f)
	beforeBytes, _ := json.Marshal(before)
	afterBytes, _ := json.Marshal(after)
	if !bytes.Equal(beforeBytes, afterBytes) || !errors.Is(m.finish(), cause) {
		t.Fatal("failed publication erased a retained prefix or cause")
	}
}
func TestFiniteMemoryDiagnosticsModeBindingPreservesOmittedClockGate(t *testing.T) {
	r, out, _ := omittedExecutionFixture(t, "clean")
	out.memoryDiagnosticsVersion = contracts.MemoryDiagnosticsVersion
	if omitted, err := r.executionClocksOmitted(); err == nil || omitted {
		t.Fatal("new mode borrowed legacy fixed-session authority")
	}
	binding, err := kaggleFixedBindingWithMemoryVersion(out.envelope, out.publication, contracts.MemoryDiagnosticsVersion)
	if err != nil {
		t.Fatal(err)
	}
	// Only this isolated synthetic marker is replaced to model a future v1 seal.
	name := filepath.Join(r.admission.root, "kaggle-cpu-session.json")
	if err = durable(name, binding); err != nil {
		t.Fatal(err)
	}
	if err = r.spool.TrackFile(r.j.Work.Assignment.AssignmentID, name); err != nil {
		t.Fatal(err)
	}
	if omitted, err := r.executionClocksOmitted(); err != nil || !omitted {
		t.Fatal("exact v1 marker broke original omitted-clock authority", err)
	}
	out.memoryDiagnosticsVersion = 0
	if omitted, err := r.executionClocksOmitted(); err == nil || omitted {
		t.Fatal("legacy mode silently adopted a v1 root")
	}
}
func TestFiniteMemoryDiagnosticsModeZeroAndFixedBinding(t *testing.T) {
	f := newCompactFixture(t)
	f.r.finiteOutput = f.o
	before, _ := json.Marshal(f.r.j)
	f.r.memoryBoundary(42, "start")
	f.r.memoryExit(42, true)
	after, _ := json.Marshal(f.r.j)
	if !bytes.Equal(before, after) || f.o.memory != nil || f.o.memoryDiagnosticsVersion != 0 {
		t.Fatal("legacy mode acquired diagnostic state")
	}
	if _, err := f.o.fs.Stat("diagnostics"); !os.IsNotExist(err) {
		t.Fatal("legacy tree gained an ad hoc namespace", err)
	}
	legacy, err := kaggleFixedBinding(f.envelope, f.p)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(legacy)
	if bytes.Contains(body, []byte("memory_diagnostics")) {
		t.Fatal("legacy fixed marker bytes changed")
	}
	next, err := kaggleFixedBindingWithMemoryVersion(f.envelope, f.p, contracts.MemoryDiagnosticsVersion)
	if err != nil || next.MemoryDiagnosticsVersion != 1 {
		t.Fatal("explicit mode not bound", err)
	}
	if err = f.h.bindKaggleFixedSessionWithMemoryVersion(f.envelope, f.p, 1); err == nil {
		t.Fatal("existing fixed root silently flipped diagnostic mode")
	}
	if _, err = kaggleFixedBindingWithMemoryVersion(f.envelope, f.p, 2); err == nil {
		t.Fatal("unsupported mode accepted")
	}
}
