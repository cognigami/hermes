package platform

import (
	"errors"
	"fmt"
	"hermes/internal/contracts"
	"math"
	"math/bits"
	"path"
	"strconv"
	"strings"
)

const maxCgroupMetadata = 1 << 20
const maxCgroupDepth = 64

// These are supplied observations, not approvals or enforcement qualification.
// The portable parser is deliberately independent of Linux syscalls.
type cgroupLevel struct{ Path, Type, CPUs, CPUMax, MemoryMax string }
type cgroupSnapshot struct {
	Membership, MountInfo, RootControllers, Affinity   string
	VerifiedCgroup2, RootInterfacesAbsent              bool
	Levels                                             []cgroupLevel
	PhysicalMemory, Blocks, AvailableBlocks, BlockSize uint64
}
type cgroupMount struct {
	Point, Member string
	Ancestors     []string
}
type cpuInterval struct{ first, last uint64 }

func unknownCgroupResources() contracts.HostObservation {
	return contracts.HostObservation{Source: "unknown", HardTreeMemory: "unknown"}
}
func cgroupPath(s string) bool {
	return len(s) > 0 && len(s) <= 4096 && strings.HasPrefix(s, "/") && path.Clean(s) == s && !strings.ContainsAny(s, "\x00\r\n\t")
}
func mountPath(s string) (string, error) {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' {
			b.WriteByte(s[i])
			continue
		}
		if i+3 >= len(s) {
			return "", errors.New("invalid mountinfo escape")
		}
		switch s[i+1 : i+4] {
		case "040":
			b.WriteByte(' ')
		case "134":
			b.WriteByte('\\')
		default:
			return "", errors.New("unsupported mountinfo path escape")
		}
		i += 3
	}
	result := b.String()
	if !cgroupPath(result) {
		return "", errors.New("invalid cgroup mount path")
	}
	return result, nil
}
func locateCgroup(membership, mountinfo string) (cgroupMount, error) {
	var result cgroupMount
	if len(membership) > maxCgroupMetadata || len(mountinfo) > maxCgroupMetadata {
		return result, errors.New("cgroup metadata exceeds bound")
	}
	rows := strings.Split(strings.TrimSuffix(membership, "\n"), "\n")
	if len(rows) != 1 || !strings.HasPrefix(rows[0], "0::") {
		return result, errors.New("unified-only cgroup membership required")
	}
	result.Member = strings.TrimPrefix(rows[0], "0::")
	if !cgroupPath(result.Member) {
		return result, errors.New("ambiguous cgroup membership path")
	}
	mounts := 0
	for _, row := range strings.Split(strings.TrimSuffix(mountinfo, "\n"), "\n") {
		fields := strings.Fields(row)
		separator := -1
		for i, f := range fields {
			if f == "-" {
				if separator != -1 {
					return result, errors.New("ambiguous mountinfo separator")
				}
				separator = i
			}
		}
		if separator < 6 || separator+4 != len(fields) {
			return result, errors.New("malformed mountinfo row")
		}
		kind := fields[separator+1]
		if kind == "cgroup" {
			return result, errors.New("cgroup v1/hybrid unsupported")
		}
		if kind != "cgroup2" {
			continue
		}
		mounts++
		root, e := mountPath(fields[3])
		if e != nil {
			return result, e
		}
		if root != "/" {
			return result, errors.New("cgroup subtree mount hides ancestors")
		}
		result.Point, e = mountPath(fields[4])
		if e != nil {
			return result, e
		}
	}
	if mounts != 1 {
		return result, errors.New("missing or ambiguous cgroup2 mount")
	}
	result.Ancestors = []string{"/"}
	if result.Member != "/" {
		prefix := ""
		for _, part := range strings.Split(strings.TrimPrefix(result.Member, "/"), "/") {
			prefix += "/" + part
			result.Ancestors = append(result.Ancestors, prefix)
		}
	}
	if len(result.Ancestors) > maxCgroupDepth {
		return result, errors.New("cgroup ancestry exceeds bound")
	}
	return result, nil
}
func readCgroupLevels(mount cgroupMount, read func(string) (string, error)) ([]cgroupLevel, error) {
	var result []cgroupLevel
	for i, ancestor := range mount.Ancestors {
		relative := strings.TrimPrefix(ancestor, "/")
		level := cgroupLevel{Path: ancestor}
		var e error
		level.CPUs, e = read(path.Join(relative, "cpuset.cpus.effective"))
		if e != nil {
			return nil, e
		}
		if i > 0 {
			level.Type, e = read(path.Join(relative, "cgroup.type"))
			if e != nil {
				return nil, e
			}
			level.CPUMax, e = read(path.Join(relative, "cpu.max"))
			if e != nil {
				return nil, e
			}
			level.MemoryMax, e = read(path.Join(relative, "memory.max"))
			if e != nil {
				return nil, e
			}
		}
		result = append(result, level)
	}
	return result, nil
}
func decimal(s string) (uint64, error) {
	if s == "" {
		return 0, errors.New("missing unsigned value")
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return 0, errors.New("invalid unsigned value")
		}
	}
	n, e := strconv.ParseUint(s, 10, 64)
	if e != nil || n > math.MaxInt64 {
		return 0, errors.New("resource value overflow")
	}
	return n, nil
}
func cpuSet(raw string) ([]cpuInterval, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > maxCgroupMetadata {
		return nil, errors.New("missing/oversized effective CPU set")
	}
	var intervals []cpuInterval
	for _, item := range strings.Split(raw, ",") {
		bounds := strings.Split(item, "-")
		if len(bounds) > 2 {
			return nil, errors.New("malformed CPU range")
		}
		first, e := decimal(bounds[0])
		if e != nil {
			return nil, e
		}
		last := first
		if len(bounds) == 2 {
			last, e = decimal(bounds[1])
			if e != nil {
				return nil, e
			}
		}
		if last < first || len(intervals) > 0 && first <= intervals[len(intervals)-1].last {
			return nil, errors.New("unordered or overlapping CPU ranges")
		}
		intervals = append(intervals, cpuInterval{first, last})
	}
	return intervals, nil
}
func intersectCPUs(a, b []cpuInterval) []cpuInterval {
	var result []cpuInterval
	for i, j := 0, 0; i < len(a) && j < len(b); {
		first, last := max(a[i].first, b[j].first), min(a[i].last, b[j].last)
		if first <= last {
			result = append(result, cpuInterval{first, last})
		}
		if a[i].last < b[j].last {
			i++
		} else {
			j++
		}
	}
	return result
}
func quotaMilli(raw string) (int64, bool, error) {
	fields := strings.Fields(raw)
	if len(fields) != 2 {
		return 0, false, errors.New("malformed cpu.max")
	}
	period, e := decimal(fields[1])
	if e != nil || period == 0 {
		return 0, false, errors.New("invalid CPU quota period")
	}
	if fields[0] == "max" {
		return 0, false, nil
	}
	quota, e := decimal(fields[0])
	if e != nil || quota == 0 {
		return 0, false, errors.New("invalid CPU quota")
	}
	hi, lo := bits.Mul64(quota, 1000)
	if hi >= period {
		return 0, false, errors.New("CPU quota millicore overflow")
	}
	value, _ := bits.Div64(hi, lo, period)
	if value > math.MaxInt64 {
		return 0, false, errors.New("CPU quota millicore overflow")
	}
	return int64(value), true, nil
}
func observeCgroupSnapshot(s cgroupSnapshot) (contracts.HostObservation, error) {
	fail := func(e error) (contracts.HostObservation, error) { return unknownCgroupResources(), e }
	mount, e := locateCgroup(s.Membership, s.MountInfo)
	if e != nil {
		return fail(e)
	}
	// cgroup.events, cpu.max and memory.max exist on physical NON-root cgroups
	// (kernel cgroup-v2 documentation). Namespaces remap paths, not that identity.
	// A visible '/' alone is never sufficient; delegated/hidden roots fail closed.
	if !s.VerifiedCgroup2 || !s.RootInterfacesAbsent {
		return fail(errors.New("effective cgroup hierarchy root not established"))
	}
	controllers := map[string]bool{}
	for _, name := range strings.Fields(s.RootControllers) {
		if controllers[name] {
			return fail(errors.New("duplicate root controller"))
		}
		controllers[name] = true
	}
	for _, name := range []string{"cpu", "memory", "cpuset"} {
		if !controllers[name] {
			return fail(fmt.Errorf("required root controller unavailable: %s", name))
		}
	}
	if len(s.Levels) != len(mount.Ancestors) {
		return fail(errors.New("incomplete ancestor inventory"))
	}
	cpus, e := cpuSet(s.Affinity)
	if e != nil {
		return fail(e)
	}
	cpuLimit := int64(math.MaxInt64)
	memory := uint64(math.MaxInt64)
	finiteMemory := false
	for i, level := range s.Levels {
		if level.Path != mount.Ancestors[i] || (i > 0 && strings.TrimSpace(level.Type) != "domain") || (i == 0 && level.Type != "") {
			return fail(errors.New("ambiguous/non-domain cgroup ancestry"))
		}
		effective, e := cpuSet(level.CPUs)
		if e != nil {
			return fail(e)
		}
		cpus = intersectCPUs(cpus, effective)
		if i == 0 {
			if level.CPUMax != "" || level.MemoryMax != "" {
				return fail(errors.New("non-root resource controls at visible root"))
			}
			continue
		}
		limit, bounded, e := quotaMilli(level.CPUMax)
		if e != nil {
			return fail(e)
		}
		if bounded {
			cpuLimit = min(cpuLimit, limit)
		}
		raw := strings.TrimSpace(level.MemoryMax)
		if raw == "max" {
			continue
		}
		limitMemory, e := decimal(raw)
		if e != nil {
			return fail(e)
		}
		memory = min(memory, limitMemory)
		finiteMemory = true
	}
	if !finiteMemory {
		return fail(errors.New("no established finite cgroup memory ceiling"))
	}
	if s.PhysicalMemory == 0 || s.PhysicalMemory > math.MaxInt64 {
		return fail(errors.New("invalid physical memory bound"))
	}
	memory = min(memory, s.PhysicalMemory)
	var count uint64
	for _, interval := range cpus {
		size := interval.last - interval.first + 1
		if size > math.MaxInt64/1000 || count > math.MaxInt64/1000-size {
			return fail(errors.New("CPU set capacity overflow"))
		}
		count += size
	}
	if count == 0 {
		return fail(errors.New("empty effective CPU intersection"))
	}
	cpuLimit = min(cpuLimit, int64(count*1000))
	if s.BlockSize == 0 || s.Blocks == 0 || s.AvailableBlocks > s.Blocks || s.Blocks > math.MaxInt64/s.BlockSize {
		return fail(errors.New("invalid/overflowing filesystem capacity"))
	}
	return contracts.HostObservation{Resources: contracts.ResourceVector{CPUMilli: cpuLimit, MemoryBytes: int64(memory), SpoolBytes: int64(s.Blocks * s.BlockSize)}, AvailableSpoolBytes: int64(s.AvailableBlocks * s.BlockSize), Source: "linux_cgroup_v2", HardTreeMemory: "unknown"}, nil
}
