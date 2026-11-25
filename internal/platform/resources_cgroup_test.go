package platform

import (
	"errors"
	"hermes/internal/contracts"
	"math"
	"reflect"
	"strings"
	"testing"
)

func cgroupFixture() cgroupSnapshot {
	return cgroupSnapshot{Membership: "0::/batch/worker\n", MountInfo: "24 1 0:22 / /sys/fs/cgroup rw,nosuid,nodev,noexec - cgroup2 cgroup rw\n", RootControllers: "cpuset cpu io memory pids\n", Affinity: "0-7", VerifiedCgroup2: true, RootInterfacesAbsent: true, PhysicalMemory: 16 << 30, Blocks: 100, AvailableBlocks: 25, BlockSize: 4096, Levels: []cgroupLevel{{Path: "/", CPUs: "0-7"}, {Path: "/batch", Type: "domain", CPUs: "0-5", CPUMax: "150000 100000", MemoryMax: "1073741824"}, {Path: "/batch/worker", Type: "domain", CPUs: "2-7", CPUMax: "max 100000", MemoryMax: "max"}}}
}
func TestCgroupEffectiveAncestorsNotLeafOrHostTotals(t *testing.T) {
	s := cgroupFixture()
	got, e := observeCgroupSnapshot(s)
	if e != nil {
		t.Fatal(e)
	}
	want := contracts.HostObservation{Resources: contracts.ResourceVector{CPUMilli: 1500, MemoryBytes: 1 << 30, SpoolBytes: 409600}, AvailableSpoolBytes: 102400, Source: "linux_cgroup_v2", HardTreeMemory: "unknown"}
	if got != want {
		t.Fatal(got, want)
	}
	s.Levels[2].CPUMax = "25000 100000"
	s.Levels[2].MemoryMax = "536870912"
	s.AvailableBlocks = 0
	got, e = observeCgroupSnapshot(s)
	if e != nil || got.Resources.CPUMilli != 250 || got.Resources.MemoryBytes != 512<<20 || got.AvailableSpoolBytes != 0 {
		t.Fatal(got, e)
	}
	s.PhysicalMemory = 256 << 20
	got, e = observeCgroupSnapshot(s)
	if e != nil || got.Resources.MemoryBytes != 256<<20 {
		t.Fatal("physical capacity did not cap established finite cgroup limit", got, e)
	}
}
func TestCgroupCPUSetIntersectionAndFractionalFloor(t *testing.T) {
	s := cgroupFixture()
	s.Affinity = "3,5,7"
	s.Levels[1].CPUMax = "max 100000"
	got, e := observeCgroupSnapshot(s)
	if e != nil || got.Resources.CPUMilli != 2000 {
		t.Fatal("CPU sets were counted without intersection", got, e)
	}
	s.Levels[2].CPUMax = "1 1000000"
	got, e = observeCgroupSnapshot(s)
	if e != nil || got.Resources.CPUMilli != 0 {
		t.Fatal("sub-millicore quota rounded up", got, e)
	}
	s.Levels[1].MemoryMax = "0"
	got, e = observeCgroupSnapshot(s)
	if e != nil || got.Resources.MemoryBytes != 0 {
		t.Fatal("zero memory ceiling became entitlement", got, e)
	}
}
func TestCgroupUnqualifiedFactsFailClosed(t *testing.T) {
	cases := map[string]func(*cgroupSnapshot){
		"private-remapped-root": func(s *cgroupSnapshot) { s.RootInterfacesAbsent = false }, "not-cgroup2": func(s *cgroupSnapshot) { s.VerifiedCgroup2 = false }, "missing-controller": func(s *cgroupSnapshot) { s.RootControllers = "cpu cpuset" }, "duplicate-controller": func(s *cgroupSnapshot) { s.RootControllers += " cpu" }, "impossible-root-type": func(s *cgroupSnapshot) { s.Levels[0].Type = "domain" }, "root-control-present": func(s *cgroupSnapshot) { s.Levels[0].MemoryMax = "max" }, "threaded": func(s *cgroupSnapshot) { s.Levels[1].Type = "threaded" }, "invalid-domain": func(s *cgroupSnapshot) { s.Levels[2].Type = "domain (invalid)" }, "missing-ancestor": func(s *cgroupSnapshot) { s.Levels = s.Levels[1:] }, "reordered-ancestor": func(s *cgroupSnapshot) { s.Levels[1], s.Levels[2] = s.Levels[2], s.Levels[1] }, "memory-unlimited": func(s *cgroupSnapshot) { s.Levels[1].MemoryMax = "max" }, "memory-negative": func(s *cgroupSnapshot) { s.Levels[1].MemoryMax = "-1" }, "memory-overflow": func(s *cgroupSnapshot) { s.Levels[1].MemoryMax = "18446744073709551615" }, "missing-memory": func(s *cgroupSnapshot) { s.Levels[1].MemoryMax = "" }, "zero-host-memory": func(s *cgroupSnapshot) { s.PhysicalMemory = 0 }, "overflow-host-memory": func(s *cgroupSnapshot) { s.PhysicalMemory = math.MaxUint64 }, "quota-missing-period": func(s *cgroupSnapshot) { s.Levels[1].CPUMax = "max" }, "quota-zero-period": func(s *cgroupSnapshot) { s.Levels[1].CPUMax = "max 0" }, "quota-zero": func(s *cgroupSnapshot) { s.Levels[1].CPUMax = "0 100000" }, "quota-overflow": func(s *cgroupSnapshot) { s.Levels[1].CPUMax = "9223372036854775807 1" }, "quota-extra": func(s *cgroupSnapshot) { s.Levels[1].CPUMax = "1 2 3" }, "cpuset-overlap": func(s *cgroupSnapshot) { s.Levels[1].CPUs = "0-5,4-7" }, "cpuset-empty": func(s *cgroupSnapshot) { s.Levels[1].CPUs = "" }, "cpuset-malformed": func(s *cgroupSnapshot) { s.Affinity = "1--2" }, "cpuset-no-intersection": func(s *cgroupSnapshot) { s.Affinity = "8-9" }, "cpuset-overflow": func(s *cgroupSnapshot) {
			s.Affinity = "0-9223372036854775807"
			for i := range s.Levels {
				s.Levels[i].CPUs = s.Affinity
			}
		}, "filesystem-overflow": func(s *cgroupSnapshot) { s.Blocks = math.MaxUint64 }, "filesystem-inconsistent": func(s *cgroupSnapshot) { s.AvailableBlocks = 101 }, "filesystem-blocksize-zero": func(s *cgroupSnapshot) { s.BlockSize = 0 }, "filesystem-empty": func(s *cgroupSnapshot) { s.Blocks = 0 }}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			s := cgroupFixture()
			change(&s)
			got, e := observeCgroupSnapshot(s)
			if e == nil || got != unknownCgroupResources() {
				t.Fatal("invalid facts became capacity/approval", got, e)
			}
		})
	}
}
func TestCgroupMountAndMembershipBoundaries(t *testing.T) {
	base := cgroupFixture()
	cases := map[string]struct{ member, mount string }{"v1": {"2:cpu:/worker\n", base.MountInfo}, "hybrid-membership": {"0::/worker\n2:memory:/worker\n", base.MountInfo}, "duplicate-membership": {base.Membership + base.Membership, base.MountInfo}, "relative-member": {"0::worker", base.MountInfo}, "traversal-member": {"0::/batch/../worker", base.MountInfo}, "double-slash": {"0::/batch//worker", base.MountInfo}, "hidden-subtree": {base.Membership, strings.Replace(base.MountInfo, "0:22 / ", "0:22 /hidden ", 1)}, "duplicate-mount": {base.Membership, base.MountInfo + base.MountInfo}, "hybrid-mount": {base.Membership, base.MountInfo + "25 1 0:23 / /old rw - cgroup cgroup rw\n"}, "no-mount": {base.Membership, "24 1 0:22 / /tmp rw - tmpfs tmpfs rw"}, "malformed": {base.Membership, "garbage"}, "bad-escape": {base.Membership, strings.Replace(base.MountInfo, "/sys/fs/cgroup", `/sys/fs/cg\777`, 1)}, "oversized": {strings.Repeat("x", maxCgroupMetadata+1), base.MountInfo}, "deep": {"0::/" + strings.Repeat("x/", maxCgroupDepth) + "leaf", base.MountInfo}}
	for name, input := range cases {
		t.Run(name, func(t *testing.T) {
			if _, e := locateCgroup(input.member, input.mount); e == nil {
				t.Fatal("ambiguous cgroup location accepted")
			}
		})
	}
	mount, e := locateCgroup(base.Membership, strings.Replace(base.MountInfo, "/sys/fs/cgroup", `/sys/fs/cg\040space`, 1))
	if e != nil || mount.Point != "/sys/fs/cg space" {
		t.Fatal("valid escaped mount rejected", mount, e)
	}
	s := base
	s.Membership = "0::/"
	s.Levels = s.Levels[:1]
	if _, e = observeCgroupSnapshot(s); e == nil {
		t.Fatal("root-self silently fell back to physical host RAM")
	}
}
func TestReadCgroupAncestorsUsesOnlyExactBoundedPaths(t *testing.T) {
	fixture := cgroupFixture()
	mount, e := locateCgroup(fixture.Membership, fixture.MountInfo)
	if e != nil {
		t.Fatal(e)
	}
	files := map[string]string{"cpuset.cpus.effective": "0-7", "batch/cgroup.type": "domain", "batch/cpuset.cpus.effective": "0-5", "batch/cpu.max": "150000 100000", "batch/memory.max": "1073741824", "batch/worker/cgroup.type": "domain", "batch/worker/cpuset.cpus.effective": "2-7", "batch/worker/cpu.max": "max 100000", "batch/worker/memory.max": "max"}
	var seen []string
	read := func(name string) (string, error) {
		seen = append(seen, name)
		value, ok := files[name]
		if !ok {
			return "", errors.New("fixture file missing: " + name)
		}
		return value, nil
	}
	levels, e := readCgroupLevels(mount, read)
	if e != nil || !reflect.DeepEqual(levels, fixture.Levels) {
		t.Fatal(levels, e)
	}
	for _, name := range seen {
		if name == "cgroup.type" || strings.Contains(name, "..") || strings.HasPrefix(name, "/") {
			t.Fatal("root type/traversal/absolute child access", name)
		}
	}
	delete(files, "batch/memory.max")
	if _, e = readCgroupLevels(mount, read); e == nil {
		t.Fatal("missing ancestor fact ignored")
	}
}
func TestCPUQuotaCheckedProductWithoutIntermediateOverflow(t *testing.T) {
	got, bounded, e := quotaMilli("9223372036854775807 1000")
	if e != nil || !bounded || got != math.MaxInt64 {
		t.Fatal(got, bounded, e)
	}
}
