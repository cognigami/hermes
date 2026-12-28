package platform

import (
	"errors"
	"math"
	"strconv"
	"strings"
)

// Samples are observations only. Nil is unavailable, never measured zero.
// ScopeID is opaque; no raw proc/cgroup metadata is exported by this API.
type RuntimeMemorySample struct {
	ScopeID      string
	CeilingBytes *int64
	CurrentBytes *int64
	OOM          *int64
	OOMKill      *int64
}

type ProcessMemorySample struct {
	StartTicks     uint64
	IdentityKnown  bool
	RSSBytes       *int64
	HighWaterBytes *int64
}

func observeProcessMemory(pid int, expectedStartTicks uint64, read func(string) (string, error)) (ProcessMemorySample, error) {
	var sample ProcessMemorySample
	if pid < 1 {
		return sample, nil
	}
	prefix := "/proc/" + strconv.Itoa(pid) + "/"
	before, err := read(prefix + "stat")
	if err != nil {
		return sample, err
	}
	identity, ok := memoryStartTicks(before, pid)
	if !ok || expectedStartTicks != 0 && identity != expectedStartTicks {
		return sample, nil
	}
	status, statusErr := read(prefix + "status")
	after, afterErr := read(prefix + "stat")
	identityAfter, ok := memoryStartTicks(after, pid)
	if !ok || identityAfter != identity {
		return sample, errors.Join(statusErr, afterErr)
	}
	sample.StartTicks, sample.IdentityKnown = identity, true
	sample.RSSBytes, sample.HighWaterBytes = memoryStatus(status)
	return sample, errors.Join(statusErr, afterErr)
}

func memoryHierarchyCeiling(limits []string) (chosen int, ceiling *int64, ok bool) {
	if len(limits) < 1 || len(limits) > maxCgroupDepth || limits[0] != "" {
		return 0, nil, false
	}
	for i, raw := range limits {
		if i == 0 {
			continue
		}
		if strings.TrimSpace(raw) == "max" {
			continue
		}
		value, valid := memoryNumber(raw)
		if !valid {
			return 0, nil, false
		}
		if ceiling == nil || *value <= *ceiling {
			chosen, ceiling = i, value
		}
	}
	return chosen, ceiling, ceiling != nil
}

func memoryNumber(raw string) (*int64, bool) {
	n, err := decimal(strings.TrimSpace(raw))
	if err != nil {
		return nil, false
	}
	v := int64(n)
	return &v, true
}
func memoryStatus(raw string) (rss, high *int64) {
	seen := map[string]bool{}
	for _, line := range strings.Split(raw, "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok || key != "VmRSS" && key != "VmHWM" {
			continue
		}
		if seen[key] {
			return nil, nil
		}
		seen[key] = true
		fields := strings.Fields(value)
		if len(fields) != 2 || fields[1] != "kB" {
			return nil, nil
		}
		v, ok := memoryNumber(fields[0])
		if !ok || *v > math.MaxInt64/1024 {
			return nil, nil
		}
		*v *= 1024
		if key == "VmRSS" {
			rss = v
		} else {
			high = v
		}
	}
	return rss, high
}
func memoryStartTicks(raw string, pid int) (uint64, bool) {
	// comm can contain spaces and ')'; numeric fields follow its final ')'.
	start, end := strings.IndexByte(raw, '('), strings.LastIndexByte(raw, ')')
	if start < 1 || end <= start {
		return 0, false
	}
	actual, err := strconv.Atoi(strings.TrimSpace(raw[:start]))
	if err != nil || actual != pid || pid < 1 {
		return 0, false
	}
	fields := strings.Fields(raw[end+1:]) // field 3 starts at index zero.
	if len(fields) < 20 {
		return 0, false
	}
	value, ok := memoryNumber(fields[19])
	if !ok || *value <= 0 {
		return 0, false
	}
	return uint64(*value), true
}
func memoryEvents(raw string) (oom, kills *int64) {
	seen := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 || seen[fields[0]] {
			return nil, nil
		}
		seen[fields[0]] = true
		value, ok := memoryNumber(fields[1])
		if !ok {
			return nil, nil
		}
		switch fields[0] {
		case "oom":
			oom = value
		case "oom_kill":
			kills = value
		}
	}
	return oom, kills
}
