package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"path/filepath"
	"time"
)

var errSpoolAdmissionWait = errors.New("known spool bytes await host admission")

type inputSpoolShortfall struct{ minimum int64 }

func (e *inputSpoolShortfall) Error() string {
	return "known immutable input footprint exceeds issued spool allocation"
}

type spoolCharge struct {
	key  string
	size int64
}

// Reserve in the existing ledger before any byte IO. Admission and ledger locks
// use the same order as ordinary host admission; no lock spans network/copy IO.
func (s *spool) reserve(ctx context.Context, owner string, charges []spoolCharge, active []string, inputKeys []string, check func(spoolSnapshot) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return errors.New("spool index closed")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, charge := range charges {
		if err = spoolRecord(tx, charge.key, charge.size, owner, false); err != nil {
			return err
		}
	}
	next := spoolSnapshot{OwnedBytes: map[string]int64{}}
	if err = tx.QueryRow("SELECT total,revision FROM spool_meta WHERE id=1").Scan(&next.TotalBytes, &next.Revision); err != nil {
		return err
	}
	next.ClosedBytes = next.TotalBytes
	for _, id := range active {
		var owned int64
		err = tx.QueryRow("SELECT bytes FROM spool_owners WHERE owner=?", id).Scan(&owned)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if owned < 0 || owned > next.ClosedBytes {
			return errors.New("inconsistent prospective spool ownership")
		}
		next.OwnedBytes[id] = owned
		next.ClosedBytes -= owned
	}
	next.PendingBytes, err = s.pendingPhysical(tx, active, inputKeys, charges)
	if err != nil {
		return err
	}
	if err = check(next); err != nil {
		return err
	}
	return tx.Commit()
}
func (m *admission) reserve(ctx context.Context, id string, charges []spoolCharge) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failure != nil {
		return m.failure
	}
	target, ok := m.entries[id]
	if !ok {
		return errors.New("input reservation has no original assignment")
	}
	active := make([]string, 0, len(m.entries))
	var inputKeys []string
	for other, entry := range m.entries {
		active = append(active, other)
		inputKeys = append(inputKeys, entry.inputKeys...)
	}
	err := m.spool.reserve(ctx, id, charges, active, inputKeys, func(next spoolSnapshot) error {
		if next.OwnedBytes[id] > target.allocation.Resources.SpoolBytes {
			return &inputSpoolShortfall{minimum: next.OwnedBytes[id]}
		}
		// Sample free space AFTER pending-file metadata. Concurrent materialization
		// can only make that earlier remaining-demand estimate conservative.
		capacity, err := m.capacity()
		if err != nil {
			return err
		}
		fits, err := m.fitsLocked(id, capacity, next)
		if err != nil {
			return err
		}
		if !fits {
			return errSpoolAdmissionWait
		}
		return nil
	})
	if err != nil && err != errSpoolAdmissionWait {
		if _, short := err.(*inputSpoolShortfall); !short && ctx.Err() == nil {
			m.failure = err
		}
	}
	return err
}
func (r *runner) reserveCharges(ctx context.Context, charges []spoolCharge) error {
	if r.admission == nil {
		return nil
	}
	for {
		err := r.admission.reserve(ctx, r.j.Work.Assignment.AssignmentID, charges)
		var short *inputSpoolShortfall
		if errors.As(err, &short) {
			r.mu.Lock()
			defer r.mu.Unlock()
			phase := "prepare"
			if len(r.j.Started) > 0 {
				phase = "unit"
			}
			return r.recordResourceStopLocked("spool_exhausted", "local_spool_accounting", phase, r.j.Work.Assignment.Allocation.Resources.SpoolBytes, contracts.ResourceVector{SpoolBytes: short.minimum})
		}
		if err != errSpoolAdmissionWait {
			return err
		}
		r.mu.Lock()
		open, gateErr := true, error(nil)
		if len(r.j.Started) == 0 {
			open, gateErr = r.gateOpenLocked()
		}
		r.mu.Unlock()
		if gateErr != nil {
			return gateErr
		}
		if !open {
			return applicationError(errors.New("start gate closed while waiting for known input storage"))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}
func (r *runner) reserveInputs(ctx context.Context) error {
	if r.admission == nil {
		return nil
	}
	var charges []spoolCharge
	seen := map[string]contracts.Artifact{}
	for _, ref := range workInputs(r.j.Work) {
		if old, ok := seen[ref.Digest]; ok {
			if old.Size != ref.Size {
				return errors.New("conflicting immutable input descriptors")
			}
			continue
		}
		seen[ref.Digest] = ref
		if ref.Size > r.cfg.MaxArtifactBytes {
			return applicationError(errors.New("input artifact exceeds configured byte bound"))
		}
		charges = append(charges, spoolCharge{key: "blob/" + ref.Digest, size: ref.Size})
		relative, err := r.spool.relative(filepath.Join(r.cfg.Root, "work", "inputs", ref.Digest))
		if err != nil {
			return err
		}
		charges = append(charges, spoolCharge{key: spoolKey(relative), size: ref.Size})
	}
	manifest := struct {
		SchemaVersion int                   `json:"schema_version"`
		Assignment    *contracts.Assignment `json:"assignment"`
		Units         []contracts.Unit      `json:"units"`
	}{1, r.j.Work.Assignment, r.j.Work.Units}
	for _, item := range []struct {
		name  string
		value any
	}{{"manifest.json", manifest}, {"package.json", r.j.Work.Package}} {
		body, err := json.Marshal(item.value)
		if err != nil {
			return err
		}
		relative, err := r.spool.relative(filepath.Join(r.cfg.Root, "work", item.name))
		if err != nil {
			return err
		}
		charges = append(charges, spoolCharge{key: spoolKey(relative), size: int64(len(body))})
	}
	return r.reserveCharges(ctx, charges)
}
func (s *spool) verifiedCopy(path string, size int64) (bool, error) {
	relative, err := s.relative(path)
	if err != nil {
		return false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return false, errors.New("spool index closed")
	}
	var stored int64
	var verified int
	err = s.db.QueryRow("SELECT size,verified FROM spool_files WHERE key=?", spoolKey(relative)).Scan(&stored, &verified)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if verified == 0 {
		return false, nil
	}
	if stored != size {
		return false, errors.New("verified private input size changed")
	}
	info, err := s.fs.Lstat(relative)
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() || info.Size() != size {
		return false, errors.New("verified private input is no longer original regular data")
	}
	return true, nil
}
func (r *runner) verifyCopy(ctx context.Context, path string, size int64) error {
	if r.spool == nil {
		return nil
	}
	relative, err := r.spool.relative(path)
	if err != nil {
		return err
	}
	return r.spool.record(ctx, spoolKey(relative), size, r.j.Work.Assignment.AssignmentID, true)
}
