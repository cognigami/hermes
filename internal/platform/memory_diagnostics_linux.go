//go:build linux

package platform

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"runtime"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
)

// Missing or inaccessible optional interfaces are unavailable. Independent
// read/Close failures are returned to the producer, not reclassified as OOM.
func readMemoryMetadata(name string) (string, error) {
	file, err := os.OpenFile(name, os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return readMemoryMetadataFile(file)
}
func readMemoryMetadataFile(file *os.File) (string, error) {
	info, statErr := file.Stat()
	if statErr != nil {
		return "", errors.Join(statErr, file.Close())
	}
	if !info.Mode().IsRegular() {
		return "", file.Close()
	}
	body, readErr := io.ReadAll(io.LimitReader(file, maxCgroupMetadata+1))
	closeErr := file.Close()
	if readErr != nil || closeErr != nil {
		return "", errors.Join(readErr, closeErr)
	}
	if len(body) > maxCgroupMetadata {
		return "", nil
	}
	return string(body), nil
}

func ObserveProcessMemory(pid int, expectedStartTicks uint64) (ProcessMemorySample, error) {
	return observeProcessMemory(pid, expectedStartTicks, readMemoryMetadata)
}

// Runtime observations never change provisioned admission or enforcement.
func ObserveRuntimeMemory() (sample RuntimeMemorySample, resultErr error) {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	read := func(name string) string {
		value, err := readMemoryMetadata(name)
		resultErr = errors.Join(resultErr, err)
		return value
	}
	membership := read("/proc/self/cgroup")
	thread := read("/proc/thread-self/cgroup")
	mountinfo := read("/proc/self/mountinfo")
	if membership != thread {
		return sample, resultErr
	}
	mount, err := locateCgroup(membership, mountinfo)
	if err != nil {
		return sample, resultErr
	} // v1, hidden/ambiguous layouts are unsupported.
	root, err := os.OpenRoot(mount.Point)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission) {
		return sample, resultErr
	}
	if err != nil {
		return sample, errors.Join(resultErr, err)
	}
	defer func() { resultErr = errors.Join(resultErr, root.Close()) }()
	readGroup := func(name string) string {
		file, openErr := root.OpenFile(name, os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
		if errors.Is(openErr, os.ErrNotExist) || errors.Is(openErr, os.ErrPermission) {
			return ""
		}
		if openErr != nil {
			resultErr = errors.Join(resultErr, openErr)
			return ""
		}
		value, readErr := readMemoryMetadataFile(file)
		resultErr = errors.Join(resultErr, readErr)
		return value
	}
	directory, err := root.OpenFile(".", os.O_RDONLY|unix.O_DIRECTORY|unix.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission) {
		return sample, resultErr
	}
	if err != nil {
		return sample, errors.Join(resultErr, err)
	}
	var filesystem unix.Statfs_t
	statErr := unix.Fstatfs(int(directory.Fd()), &filesystem)
	closeErr := directory.Close()
	if statErr != nil || closeErr != nil {
		return sample, errors.Join(resultErr, statErr, closeErr)
	}
	if filesystem.Type != unix.CGROUP2_SUPER_MAGIC {
		return sample, resultErr
	}
	// Preserve the existing physical-root proof. Namespace '/' is not proof.
	for _, name := range []string{"cgroup.events", "cgroup.type", "cpu.max", "memory.max"} {
		_, err = root.Lstat(name)
		if !errors.Is(err, os.ErrNotExist) {
			if err != nil && !errors.Is(err, os.ErrPermission) {
				resultErr = errors.Join(resultErr, err)
			}
			return sample, resultErr
		}
	}
	controllerText := readGroup("cgroup.controllers")
	controllers := strings.Fields(controllerText)
	hasMemory := false
	seenControllers := map[string]bool{}
	for _, controller := range controllers {
		if seenControllers[controller] {
			return sample, resultErr
		}
		seenControllers[controller] = true
		if controller == "memory" {
			hasMemory = true
		}
	}
	if !hasMemory {
		return sample, resultErr
	}
	limits := make([]string, len(mount.Ancestors))
	for i, ancestor := range mount.Ancestors {
		if i == 0 {
			continue
		}
		base := strings.TrimPrefix(ancestor, "/")
		if strings.TrimSpace(readGroup(path.Join(base, "cgroup.type"))) != "domain" {
			return sample, resultErr
		}
		limits[i] = readGroup(path.Join(base, "memory.max"))
	}
	chosenIndex, ceiling, valid := memoryHierarchyCeiling(limits)
	if !valid {
		return sample, resultErr
	}
	chosen := strings.TrimPrefix(mount.Ancestors[chosenIndex], "/")
	var physical unix.Sysinfo_t
	if err = unix.Sysinfo(&physical); err != nil {
		return sample, errors.Join(resultErr, err)
	}
	unit := uint64(physical.Unit)
	if unit == 0 || uint64(physical.Totalram) > math.MaxInt64/unit {
		return sample, resultErr
	}
	physicalBytes := int64(uint64(physical.Totalram) * unit)
	if physicalBytes <= 0 {
		return sample, resultErr
	}
	if physicalBytes < *ceiling {
		*ceiling = physicalBytes
	}
	info, err := root.Stat(chosen)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission) {
		return sample, resultErr
	}
	if err != nil {
		return sample, errors.Join(resultErr, err)
	}
	identity, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return sample, resultErr
	}
	current, currentOK := memoryNumber(readGroup(path.Join(chosen, "memory.current")))
	oom, kills := memoryEvents(readGroup(path.Join(chosen, "memory.events")))
	// Do not combine controls, membership or a replaced group's counters.
	if read("/proc/self/cgroup") != membership || read("/proc/thread-self/cgroup") != thread || read("/proc/self/mountinfo") != mountinfo || readGroup("cgroup.controllers") != controllerText {
		return sample, resultErr
	}
	for i, ancestor := range mount.Ancestors {
		if i == 0 {
			continue
		}
		base := strings.TrimPrefix(ancestor, "/")
		if readGroup(path.Join(base, "memory.max")) != limits[i] || strings.TrimSpace(readGroup(path.Join(base, "cgroup.type"))) != "domain" {
			return sample, resultErr
		}
	}
	after, err := root.Stat(chosen)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission) {
		return sample, resultErr
	}
	if err != nil {
		return sample, errors.Join(resultErr, err)
	}
	afterID, ok := after.Sys().(*syscall.Stat_t)
	if !ok || identity.Dev != afterID.Dev || identity.Ino != afterID.Ino {
		return sample, resultErr
	}
	sample.ScopeID = contracts.Hash([]byte(fmt.Sprintf("%s\n%s\n%s\n%d:%d", membership, mountinfo, chosen, identity.Dev, identity.Ino)))
	sample.CeilingBytes, sample.OOM, sample.OOMKill = ceiling, oom, kills
	if currentOK {
		sample.CurrentBytes = current
	}
	return sample, resultErr
}
