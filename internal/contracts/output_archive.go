package contracts

import (
	"errors"
	"math"
	"time"
)

const OutputArchivePrefixHeader = "X-Hermes-Publication-Prefix"

// Present only for an original pinned source that explicitly enabled v1.
const OutputArchiveMemoryVersionHeader = "X-Hermes-Memory-Diagnostics-Version"
const OutputArchiveCompleteTrailer = "X-Hermes-Archive-Complete"

// OutputArchiveLimits is explicit operator transport/extraction authority, not
// an execution budget or a derivation from per-file artifact limits. All archive
// entries, including ignored working files, consume the applicable limits.
type OutputArchiveLimits struct {
	SchemaVersion    int   `json:"schema_version"`
	MaxArchiveBytes  int64 `json:"max_archive_bytes"`
	MaxExpandedBytes int64 `json:"max_expanded_bytes"`
	MaxEntries       int64 `json:"max_entries"`
	TimeoutSeconds   int64 `json:"timeout_seconds"`
}

func (l OutputArchiveLimits) Validate() error {
	if l.SchemaVersion != Version || l.MaxArchiveBytes < 1 || l.MaxArchiveBytes == math.MaxInt64 || l.MaxExpandedBytes < 1 || l.MaxExpandedBytes == math.MaxInt64 || l.MaxEntries < 1 || l.MaxEntries == math.MaxInt64 || l.TimeoutSeconds < 1 || l.TimeoutSeconds > math.MaxInt64/int64(time.Second) {
		return errors.New("explicit finite output archive byte, entry and transfer-time limits required")
	}
	return nil
}

// OutputArchiveRequest binds one operator retrieval to its existing advisory
// action. The controller revalidates its immutable identity; the action itself
// never grants execution, acceptance, cancellation or accounting authority.
type OutputArchiveRequest struct {
	SchemaVersion int                 `json:"schema_version"`
	Action        DownloadAction      `json:"action"`
	Limits        OutputArchiveLimits `json:"limits"`
}

func (r OutputArchiveRequest) Validate() error {
	if r.SchemaVersion != Version || r.Action.Kind != "manual_saved_outputs" {
		return errors.New("one saved-output download action required")
	}
	if err := r.Action.Validate(); err != nil {
		return err
	}
	return r.Limits.Validate()
}
