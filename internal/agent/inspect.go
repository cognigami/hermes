package agent

import (
	"encoding/json"
	"errors"
	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
	"os"
	"path/filepath"
)

type LocalAssignmentInspection struct {
	AssignmentID     string `json:"assignment_id"`
	AssignmentDigest string `json:"assignment_digest"`
	JournalDigest    string `json:"journal_digest"`
	ProcessStarted   bool   `json:"process_started"`
	Quiescent        bool   `json:"quiescent"`
	Uncertain        bool   `json:"uncertain"`
	Started          int    `json:"started"`
	Candidates       int    `json:"candidates"`
	Delivered        int    `json:"delivered"`
	FinalSent        bool   `json:"final_sent"`
	State            string `json:"state"`
	Reason           string `json:"reason,omitempty"`
}
type LocalQuiescence struct {
	SchemaVersion   int                         `json:"schema_version"`
	WorkerID        string                      `json:"worker_id,omitempty"`
	SessionID       string                      `json:"session_id,omitempty"`
	State           string                      `json:"state"`
	Reason          string                      `json:"reason,omitempty"`
	PendingDelivery int                         `json:"pending_delivery"`
	Assignments     []LocalAssignmentInspection `json:"assignments,omitempty"`
}

// CheckLocalQuiescence is a read-only snapshot under the host lock. Callers must
// disable managed starts first and serialize lifecycle operations. Its released
// lock is not exclusion against a later concurrent manual start or uninstall.
// Uncertain owners do not truncate the bounded inventory. No payload is opened
// and a zero candidate count is never interpreted as process termination proof.
func CheckLocalQuiescence(root string) LocalQuiescence {
	result := LocalQuiescence{SchemaVersion: 1, State: "uncertain"}
	fail := func(reason string) LocalQuiescence { result.State = "uncertain"; result.Reason = reason; return result }
	lock, err := lockExistingHost(root)
	if err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			result.State = "busy"
			result.Reason = "host authority is active"
			return result
		}
		return fail("existing host lock/metadata unavailable")
	}
	defer lock.Close()
	inspect := func(j journal, raw []byte) error {
		if err := validateWork(j.Work); err != nil {
			return err
		}
		if err := validateRetainedProgress(j); err != nil {
			return err
		}
		a := j.Work.Assignment
		if a == nil || a.WorkerID != result.WorkerID || a.SessionID != result.SessionID {
			return errors.New("journal identity mismatch")
		}
		digest, _ := contracts.Digest(*a)
		summary := LocalAssignmentInspection{AssignmentID: a.AssignmentID, AssignmentDigest: digest, JournalDigest: contracts.Hash(raw), ProcessStarted: j.ProcessStarted, Quiescent: j.Quiescent, Uncertain: j.Uncertain, Started: len(j.Started), Candidates: len(j.Candidates), Delivered: j.Delivered, FinalSent: j.FinalSent, State: "quiescent"}
		if j.Uncertain || j.ProcessStarted && !j.Quiescent {
			summary.State = "uncertain"
			summary.Reason = "process exit is not proven"
		} else if !j.ProcessStarted {
			summary.State = "never_launched"
		}
		result.Assignments = append(result.Assignments, summary)
		result.PendingDelivery += len(j.Candidates) - j.Delivered
		if !j.FinalSent {
			result.PendingDelivery++
		}
		return nil
	}
	if _, err = os.Lstat(filepath.Join(root, "active.json")); errors.Is(err, os.ErrNotExist) {
		// Retain the existing read-only legacy inspector, never migrate legacy state
		// or offer it the connected native recovery operation.
		b, err := existingMetadata(filepath.Join(root, "identity.json"), contracts.MaxMetadataBytes)
		var identity struct{ Worker, Session string }
		if err != nil || json.Unmarshal(b, &identity) != nil || identity.Worker == "" || identity.Session == "" {
			return fail("host identity missing or invalid")
		}
		result.WorkerID, result.SessionID = identity.Worker, identity.Session
		active, err := os.ReadDir(filepath.Join(root, "active"))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return fail("active execution metadata unreadable")
		}
		if len(active) > 0 {
			return fail("legacy state has unindexed active execution metadata")
		}
		b, err = existingMetadata(filepath.Join(root, "journal.json"), maxPersistedJournalBytes)
		if err != nil {
			return fail("retained journal/inventory missing")
		}
		var j journal
		if err = json.Unmarshal(b, &j); err != nil {
			return fail("invalid legacy journal")
		}
		if err = inspect(j, b); err != nil {
			return fail("invalid legacy journal progress")
		}
	} else {
		h, raw, err := readRetainedHost(root)
		if err != nil {
			return fail("retained host inventory invalid or unavailable")
		}
		result.WorkerID, result.SessionID = h.cfg.WorkerID, h.cfg.SessionID
		for _, entry := range h.inventory.Entries {
			if err = inspect(h.active[entry.AssignmentID].j, raw[entry.AssignmentID]); err != nil {
				return fail("retained journal progress invalid")
			}
		}
	}
	result.State = "quiescent"
	for _, summary := range result.Assignments {
		if summary.State == "uncertain" {
			return fail("one or more process exits are not proven")
		}
	}
	return result
}
