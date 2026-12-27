package kaggle

import (
	"bytes"
	"encoding/json"
)

// This is an explicit operational interpretation of a decoded application
// rejection, not a generic HTTP error or proof that no notebook metadata exists.
// The number in the message is never imported as operator quota authority.
func cpuQualifiedCapacityRefusal(saved cpuSaveResponse) bool {
	return saved.Error == "Maximum batch CPU session count of 5 reached" &&
		saved.KernelID == 0 && (saved.VersionNumber == nil || *saved.VersionNumber == 0) &&
		saved.Ref == "" && saved.URL == "" &&
		len(saved.InvalidDatasetSources)+len(saved.InvalidKernelSources)+len(saved.InvalidCompetitionSources)+len(saved.InvalidModelSources) == 0
}

// These exact KernelWorkerStatus names come from pinned SDK 0.1.38. This
// operational policy classifies logical execution, not sandbox/VM teardown.
// A cancellation-request response is not this exact-execution status observation.
func cpuLogicalTerminal(raw json.RawMessage) bool {
	return cpuTerminalStatus(raw) != ""
}

func cpuTerminalStatus(raw json.RawMessage) TerminalStatus {
	switch string(bytes.TrimSpace(raw)) {
	case `"COMPLETE"`:
		return TerminalComplete
	case `"ERROR"`:
		return TerminalError
	case `"CANCEL_ACKNOWLEDGED"`:
		return TerminalCancelAcknowledged
	default:
		return ""
	}
}
