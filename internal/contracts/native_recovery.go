package contracts

import (
	"errors"
	"strings"
	"unicode/utf8"
)

// NativeTerminationConfirmation is an explicit operator assertion of independently
// established termination of one original connected execution. It is not a
// process observation, an irrecoverable-spool-loss assertion or renewed rights.
type NativeTerminationConfirmation struct {
	SchemaVersion         int    `json:"schema_version"`
	RequestID             string `json:"request_id"`
	WorkerID              string `json:"worker_id"`
	SessionID             string `json:"session_id"`
	AssignmentID          string `json:"assignment_id"`
	AssignmentDigest      string `json:"assignment_digest"`
	ExpectedJournalDigest string `json:"expected_journal_digest"`
	ExecutionTerminated   bool   `json:"execution_terminated"`
	EvidenceKind          string `json:"evidence_kind"`
	Reason                string `json:"reason"`
}

func (r NativeTerminationConfirmation) Validate() error {
	if version(r.SchemaVersion) != nil || !id(r.RequestID) || !id(r.WorkerID) || !id(r.SessionID) || !id(r.AssignmentID) || !validDigest(r.AssignmentDigest) || !validDigest(r.ExpectedJournalDigest) || !r.ExecutionTerminated || (r.EvidenceKind != "operator_exact_execution_terminated" && r.EvidenceKind != "operator_confirmed_machine_shutdown") || strings.TrimSpace(r.Reason) == "" || len(r.Reason) > 4096 || !utf8.ValidString(r.Reason) || strings.ContainsRune(r.Reason, 0) {
		return errors.New("exact original identity and positive external execution termination confirmation required")
	}
	return nil
}

// NativeRecoveryResult describes ordinary retained-result delivery and FINAL
// acknowledgment. It never claims the old process was observed by this command.
type NativeRecoveryResult struct {
	SchemaVersion     int    `json:"schema_version"`
	RequestID         string `json:"request_id"`
	WorkerID          string `json:"worker_id"`
	SessionID         string `json:"session_id"`
	AssignmentID      string `json:"assignment_id"`
	AssignmentDigest  string `json:"assignment_digest"`
	EvidenceKind      string `json:"evidence_kind"`
	FinalAcknowledged bool   `json:"final_acknowledged"`
	Archived          bool   `json:"archived"`
	Candidates        int    `json:"candidates"`
	Delivered         int    `json:"delivered"`
	Completed         int    `json:"completed"`
	Interrupted       int    `json:"interrupted"`
	NeverStarted      int    `json:"never_started"`
}
