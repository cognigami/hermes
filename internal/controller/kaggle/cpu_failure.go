package kaggle

import "strings"

// NotebookFailureReason is an allowlisted notebook-level provider report. It is
// not measured per-member resource evidence, an allocation estimate or retry
// authority. Arbitrary provider text must never be substituted for these values.
type NotebookFailureReason string

const (
	NotebookFailureUnspecified    NotebookFailureReason = "provider_error_unspecified"
	NotebookFailureReportedMemory NotebookFailureReason = "provider_reported_memory_exhaustion"
)

func (r NotebookFailureReason) Valid() bool {
	return r == NotebookFailureUnspecified || r == NotebookFailureReportedMemory
}

// Summary returns static safe wording, including for empty or unknown values.
func (r NotebookFailureReason) Summary() string {
	if r == NotebookFailureReportedMemory {
		return "Provider reported notebook-level memory exhaustion; this is not a measured per-member OOM or required allocation."
	}
	return "Provider reported a notebook error; no allowlisted reason is available."
}

// Classification is deliberately bounded exact matching, not a general parser
// or diagnostic heuristic. Call only after original exact-execution correlation
// has qualified ERROR; neither provider wording nor this enum grants new rights.
func cpuNotebookFailureReason(message string) NotebookFailureReason {
	if len(message) <= 4096 && strings.TrimSpace(message) == "Your notebook tried to allocate more memory than is available." {
		return NotebookFailureReportedMemory
	}
	return NotebookFailureUnspecified
}
