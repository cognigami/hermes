//go:build linux

package platform

import (
	"errors"
	"fmt"
	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
	"io"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"unsafe"
)

// ObserveResources samples the fully visible unified hierarchy, not approved
// rights or a hard-enforcement qualification. Delegated roots hiding ancestors,
// v1/hybrid layouts and unlimited memory are deliberately unsupported.
func ObserveResources(spoolPath string) (contracts.HostObservation, error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	fail := func(e error) (contracts.HostObservation, error) {
		return unknownCgroupResources(), fmt.Errorf("observe effective Linux resources: %w", e)
	}
	membership, e := readLinuxMetadata("/proc/self/cgroup")
	if e != nil {
		return fail(e)
	}
	thread, e := readLinuxMetadata("/proc/thread-self/cgroup")
	if e != nil {
		return fail(e)
	}
	if membership != thread {
		return fail(errors.New("process/thread cgroup membership differs"))
	}
	mountinfo, e := readLinuxMetadata("/proc/self/mountinfo")
	if e != nil {
		return fail(e)
	}
	mount, e := locateCgroup(membership, mountinfo)
	if e != nil {
		return fail(e)
	}
	fs, e := os.OpenRoot(mount.Point)
	if e != nil {
		return fail(e)
	}
	defer fs.Close()
	directory, e := fs.OpenFile(".", os.O_RDONLY|unix.O_DIRECTORY|unix.O_NONBLOCK, 0)
	if e != nil {
		return fail(e)
	}
	var kind unix.Statfs_t
	e = unix.Fstatfs(int(directory.Fd()), &kind)
	directory.Close()
	if e != nil {
		return fail(e)
	}
	if kind.Type != unix.CGROUP2_SUPER_MAGIC {
		return fail(errors.New("mount is not genuine cgroup2 filesystem"))
	}
	// These interfaces are defined only on physical non-root cgroups. A cgroup
	// namespace remap to '/' does not erase them. ENOENT is required; permissions
	// or other failures are not absence. cgroup.type MUST NOT be read at real root.
	for _, name := range []string{"cgroup.events", "cgroup.type", "cpu.max", "memory.max"} {
		_, e := fs.Lstat(name)
		if !errors.Is(e, os.ErrNotExist) {
			if e == nil {
				e = errors.New("non-root interface at visible root: " + name)
			}
			return fail(e)
		}
	}
	read := func(name string) (string, error) {
		f, e := fs.OpenFile(name, os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
		if e != nil {
			return "", e
		}
		return readLinuxMetadataFile(f)
	}
	controllers, e := read("cgroup.controllers")
	if e != nil {
		return fail(e)
	}
	levels, e := readCgroupLevels(mount, read)
	if e != nil {
		return fail(e)
	}
	var affinity unix.CPUSet
	if e = unix.SchedGetaffinity(0, &affinity); e != nil {
		return fail(e)
	}
	var ids []string
	for cpu := 0; cpu < int(unsafe.Sizeof(affinity))*8; cpu++ {
		if affinity.IsSet(cpu) {
			ids = append(ids, strconv.Itoa(cpu))
		}
	}
	if len(ids) == 0 {
		return fail(errors.New("empty native CPU affinity"))
	}
	var memory unix.Sysinfo_t
	if e = unix.Sysinfo(&memory); e != nil {
		return fail(e)
	}
	unit := uint64(memory.Unit)
	if unit == 0 || uint64(memory.Totalram) > math.MaxInt64/unit {
		return fail(errors.New("native memory byte overflow"))
	}
	var disk unix.Statfs_t
	if e = unix.Statfs(spoolPath, &disk); e != nil {
		return fail(e)
	}
	if disk.Frsize <= 0 {
		return fail(errors.New("invalid filesystem block size"))
	}
	// Detect observed migration/control changes instead of mixing those samples.
	after, e := readLinuxMetadata("/proc/self/cgroup")
	if e != nil {
		return fail(e)
	}
	afterThread, e := readLinuxMetadata("/proc/thread-self/cgroup")
	if e != nil {
		return fail(e)
	}
	afterMount, e := readLinuxMetadata("/proc/self/mountinfo")
	if e != nil {
		return fail(e)
	}
	afterControllers, e := read("cgroup.controllers")
	if e != nil {
		return fail(e)
	}
	afterLevels, e := readCgroupLevels(mount, read)
	if e != nil {
		return fail(e)
	}
	var afterAffinity unix.CPUSet
	if e = unix.SchedGetaffinity(0, &afterAffinity); e != nil {
		return fail(e)
	}
	if after != membership || afterThread != thread || afterMount != mountinfo || afterControllers != controllers || afterAffinity != affinity || len(afterLevels) != len(levels) {
		return fail(errors.New("resource membership/inventory changed during observation"))
	}
	for i := range levels {
		if levels[i] != afterLevels[i] {
			return fail(errors.New("ancestor controls changed during observation"))
		}
	}
	return observeCgroupSnapshot(cgroupSnapshot{Membership: membership, MountInfo: mountinfo, RootControllers: controllers, Affinity: strings.Join(ids, ","), VerifiedCgroup2: true, RootInterfacesAbsent: true, Levels: levels, PhysicalMemory: uint64(memory.Totalram) * unit, Blocks: disk.Blocks, AvailableBlocks: disk.Bavail, BlockSize: uint64(disk.Frsize)})
}
func readLinuxMetadata(name string) (string, error) {
	file, e := os.OpenFile(name, os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
	if e != nil {
		return "", e
	}
	return readLinuxMetadataFile(file)
}
func readLinuxMetadataFile(file *os.File) (string, error) {
	defer file.Close()
	info, e := file.Stat()
	if e != nil {
		return "", e
	}
	if !info.Mode().IsRegular() {
		return "", errors.New("resource metadata is not regular")
	}
	data, e := io.ReadAll(io.LimitReader(file, maxCgroupMetadata+1))
	if e != nil {
		return "", e
	}
	if len(data) > maxCgroupMetadata {
		return "", errors.New("resource metadata exceeds bound")
	}
	return string(data), nil
}
