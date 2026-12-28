//go:build !linux

package platform

func ObserveProcessMemory(pid int, expectedStartTicks uint64) (ProcessMemorySample, error) {
	return ProcessMemorySample{}, nil
}
func ObserveRuntimeMemory() (RuntimeMemorySample, error) {
	return RuntimeMemorySample{}, nil
}
