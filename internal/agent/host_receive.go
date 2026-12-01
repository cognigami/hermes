package agent

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// A receiving marker is durable proof that no execution was authorized yet.
// It is not permission to reconstruct arbitrary missing active journals.
func (h *host) receivePrefix() (journal, bool, error) {
	var j journal
	entry := h.inventory.Receiving
	if entry == nil || entry.AssignmentID == "" || !spoolDigest(entry.Digest) {
		return j, false, errors.New("invalid receive intent")
	}
	dir := h.assignmentRoot(entry.AssignmentID)
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return j, false, nil
	}
	if err != nil {
		return j, false, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return j, false, errors.New("receive prefix is not an owned real directory")
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		return j, false, err
	}
	for _, file := range files {
		if file.Name() != "journal.json" && !strings.HasPrefix(file.Name(), ".journal-") {
			return j, false, errors.New("receive prefix contains execution or foreign state")
		}
		info, err := os.Lstat(filepath.Join(dir, file.Name()))
		if err != nil {
			return j, false, err
		}
		if !info.Mode().IsRegular() {
			return j, false, errors.New("receive prefix contains nonregular metadata")
		}
	}
	body, err := os.ReadFile(filepath.Join(dir, "journal.json"))
	if errors.Is(err, os.ErrNotExist) {
		return j, false, nil
	}
	if err != nil {
		return j, false, err
	}
	if err = json.Unmarshal(body, &j); err != nil {
		return j, false, err
	}
	if err = h.validateEntry(*entry, j); err != nil {
		return j, false, err
	}
	if j.ProcessStarted || len(j.Started) != 0 || len(j.Candidates) != 0 || j.Delivered != 0 || j.ReceiptAcknowledged || j.Quiescent || j.FinalSent || j.Uncertain || j.GateClosed || j.ReconcileRevision != 0 || j.AllocationAdmitted || j.ResourceStop != nil || j.Finite != nil || j.LaunchFailed || j.Control.Revision != 0 || j.OperationalReason != "" || j.ResourceStopAcknowledged {
		return j, false, errors.New("receive intent contradicts clean initial journal")
	}
	return j, true, nil
}
func (h *host) recoverReceive() error {
	entry := h.inventory.Receiving
	if entry == nil {
		return nil
	}
	for _, active := range h.inventory.Entries {
		if active.AssignmentID == entry.AssignmentID {
			return errors.New("receive intent conflicts with published active entry")
		}
	}
	j, complete, err := h.receivePrefix()
	if err != nil {
		return err
	}
	if !complete {
		return nil
	} // Only exact pending-poll/sealed-work replay may complete this prefix.
	if len(h.inventory.Entries) >= maxActiveJournals {
		return errors.New("receive recovery exceeds active journal bound")
	}
	if j.Work.Assignment.WorkerID != h.cfg.WorkerID || j.Work.Assignment.SessionID != h.cfg.SessionID {
		return errors.New("receive intent belongs to another host execution")
	}
	h.inventory.Entries = append(h.inventory.Entries, *entry)
	h.inventory.Receiving = nil
	h.inventory.Pending = nil
	h.inventory.Reconciled = true
	h.inventory.Revision++
	return h.save()
}
