package platform

import (
	"errors"
	"io"
	"strings"
	"testing"
)

func memoryStatFixture(ticks string) string {
	fields := make([]string, 20)
	for i := range fields {
		fields[i] = "0"
	}
	fields[0], fields[19] = "R", ticks
	return "42 (private ) command) " + strings.Join(fields, " ")
}
func TestMemoryDiagnosticsNumericParsersAreBoundedAndLeaderOnly(t *testing.T) {
	rss, high := memoryStatus("Name:\tPRIVATE\nVmRSS:\t2 kB\nVmHWM:\t5 kB\n")
	if rss == nil || high == nil || *rss != 2048 || *high != 5120 {
		t.Fatal("numeric leader status was not converted from KiB")
	}
	for _, raw := range []string{"VmRSS: -1 kB", "VmRSS: 9223372036854775807 kB", "VmRSS: 1 bytes", "VmRSS: 1 kB\nVmRSS: 2 kB"} {
		if rss, _ := memoryStatus(raw); rss != nil {
			t.Fatal("malformed/overflow/duplicate RSS accepted")
		}
	}
	if ticks, ok := memoryStartTicks(memoryStatFixture("123"), 42); !ok || ticks != 123 {
		t.Fatal("comm punctuation changed process identity parsing")
	}
	if _, ok := memoryStartTicks(memoryStatFixture("123"), 43); ok {
		t.Fatal("foreign PID accepted")
	}
	oom, kills := memoryEvents("low 0\noom 0\noom_kill 2\noom_group_kill 0\n")
	if oom == nil || *oom != 0 || kills == nil || *kills != 2 {
		t.Fatal("unknown counter confused with measured zero")
	}
	for _, raw := range []string{"oom -1", "oom 1\noom 2", "oom 9223372036854775808", "oom"} {
		if oom, kills := memoryEvents(raw); oom != nil || kills != nil {
			t.Fatal("invalid counter accepted")
		}
	}
}
func TestMemoryDiagnosticsVisibleHierarchyIsNotAnAssumedEffectiveQuota(t *testing.T) {
	index, ceiling, ok := memoryHierarchyCeiling([]string{"", "100", "max", "200"})
	if !ok || index != 1 || ceiling == nil || *ceiling != 100 {
		t.Fatal("smaller parent ceiling was ignored")
	}
	index, ceiling, ok = memoryHierarchyCeiling([]string{"", "100", "100"})
	if !ok || index != 2 || *ceiling != 100 {
		t.Fatal("equal caps did not choose the nearest scoped group")
	}
	for _, limits := range [][]string{{}, {""}, {"", "max"}, {"", ""}, {"", "-1"}, {"", "9223372036854775808"}, {"100", "100"}, make([]string, maxCgroupDepth+1)} {
		if _, _, ok := memoryHierarchyCeiling(limits); ok {
			t.Fatal("missing/unlimited/malformed hierarchy became a finite effective ceiling")
		}
	}
	for _, fixture := range []struct{ member, mount string }{
		{"0::/work", "1 2 0:1 /delegated /cg rw - cgroup2 none rw"},
		{"1:memory:/work", "1 2 0:1 / /cg rw - cgroup2 none rw"},
		{"0::/work", "1 2 0:1 / /cg rw - cgroup none rw"},
	} {
		if _, err := locateCgroup(fixture.member, fixture.mount); err == nil {
			t.Fatal("unsupported/hidden hierarchy became effective capacity")
		}
	}
}
func TestMemoryDiagnosticsOwnedStartIdentityAndFailureProvenance(t *testing.T) {
	read := func(name string) (string, error) {
		switch name {
		case "/proc/42/stat":
			return memoryStatFixture("123"), nil
		case "/proc/42/status":
			return "VmRSS: 2 kB\nVmHWM: 5 kB\n", nil
		}
		t.Fatal("reader discovered an unrelated process", name)
		return "", nil
	}
	sample, err := observeProcessMemory(42, 123, read)
	if err != nil || !sample.IdentityKnown || sample.StartTicks != 123 || sample.RSSBytes == nil || *sample.RSSBytes != 2048 {
		t.Fatal("owned numeric sample unavailable", err)
	}
	sample, err = observeProcessMemory(42, 124, read)
	if err != nil || sample.IdentityKnown || sample.RSSBytes != nil {
		t.Fatal("reused PID became original process")
	}
	calls := 0
	sample, err = observeProcessMemory(42, 123, func(name string) (string, error) {
		if strings.HasSuffix(name, "status") {
			return "VmRSS: 2 kB", nil
		}
		calls++
		if calls == 1 {
			return memoryStatFixture("123"), nil
		}
		return memoryStatFixture("124"), nil
	})
	if err != nil || sample.IdentityKnown || sample.RSSBytes != nil {
		t.Fatal("identity change during observation was not unknown")
	}
	closeCause := errors.New("independent synthetic close failure")
	sample, err = observeProcessMemory(42, 123, func(name string) (string, error) {
		if strings.HasSuffix(name, "status") {
			return "", errors.Join(io.ErrUnexpectedEOF, closeCause)
		}
		return memoryStatFixture("123"), nil
	})
	if !errors.Is(err, io.ErrUnexpectedEOF) || !errors.Is(err, closeCause) || sample.RSSBytes != nil {
		t.Fatal("read/close failure became a memory diagnosis", err)
	}
}
