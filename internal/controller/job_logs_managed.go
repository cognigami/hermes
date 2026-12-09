package controller

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"

	"hermes/internal/controller/kaggle"
)

const jobLogOwnerCache = 128
const jobLogClosedTail = 64
const jobLogSnapshotEntries = 4096

var errJobLogSnapshotBound = errors.New("job log snapshot limit")

type managedJobLogState struct {
	count  int
	digest [sha256.Size]byte
	final  bool
}

type managedJobLogCache struct {
	states map[string]managedJobLogState
	order  []string
}

func (cache *managedJobLogCache) put(id string, state managedJobLogState) {
	if cache.states == nil {
		cache.states = make(map[string]managedJobLogState)
	}
	if _, ok := cache.states[id]; !ok {
		if len(cache.order) == jobLogOwnerCache {
			delete(cache.states, cache.order[0])
			cache.order = cache.order[1:]
			writeJobLog(jobLog{Event: "job_log_gap", Backend: "kaggle", Reason: "owner_cache_evicted"})
		}
		cache.order = append(cache.order, id)
	}
	cache.states[id] = state
}

func managedJobLogBase(owner ManagedSession) jobLog {
	return jobLog{Event: "job_log", Backend: "kaggle", OwnerID: owner.ID,
		NotebookOwner: owner.Execution.Owner, NotebookSlug: owner.Execution.Slug, NotebookVersion: owner.Execution.Version}
}

// RunManagedJobLogs is an observation-only companion to the managed service.
// Sequential, bounded provider reads cannot hold the owner's advancement loop.
// Closed history is intentionally a bounded tail, not an archival backfill.
func (c *Controller) RunManagedJobLogs(ctx context.Context, source ManagedLogSource, interval time.Duration) error {
	if interval < 0 {
		return errors.New("job log interval must not be negative")
	}
	if interval == 0 || source == nil {
		return nil
	}
	cache := &managedJobLogCache{}
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		c.managedJobLogPass(ctx, source, cache)
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *Controller) managedJobLogPass(ctx context.Context, source ManagedLogSource, cache *managedJobLogCache) {
	// Close each metadata page before any provider/log IO. Nonclosed metadata is
	// keyset-paged; only the most recently sealed 64 closed owners are included.
	after := ""
	for ctx.Err() == nil {
		rows, err := c.db.QueryContext(ctx, `SELECT id FROM managed_sessions
WHERE provider_kind=? AND id>? AND (phase!='closed' OR rowid IN
 (SELECT rowid FROM managed_sessions WHERE provider_kind=? AND phase='closed' ORDER BY rowid DESC LIMIT ?))
ORDER BY id LIMIT 64`, fixedCPUPlannedKind, after, fixedCPUPlannedKind, jobLogClosedTail)
		if err != nil {
			writeJobLog(jobLog{Event: "job_log_gap", Backend: "kaggle", Reason: "owner_inventory_unavailable"})
			return
		}
		var ids []string
		for rows.Next() {
			var id string
			if err = rows.Scan(&id); err != nil {
				break
			}
			ids = append(ids, id)
		}
		err = errors.Join(err, rows.Err(), rows.Close())
		if err != nil {
			writeJobLog(jobLog{Event: "job_log_gap", Backend: "kaggle", Reason: "owner_inventory_unavailable"})
			return
		}
		for _, id := range ids {
			if ctx.Err() != nil {
				return
			}
			owner, err := c.managedLogOwner(ctx, id)
			if errors.Is(err, ErrManagedUnavailable) {
				// An unverified hint or pre-submit owner has no log authority.
				continue
			}
			if err != nil {
				writeJobLog(jobLog{Event: "job_log_gap", Backend: "kaggle", OwnerID: id, Reason: "owner_binding_unavailable"})
				continue
			}
			previous, known := cache.states[id]
			if known && previous.final && owner.Phase == ManagedClosed {
				continue
			}
			state := c.observeManagedJobLogs(ctx, source, owner, previous, known)
			cache.put(id, state)
		}
		if len(ids) < 64 {
			return
		}
		after = ids[len(ids)-1]
	}
}

func jobLogDigest(previous [sha256.Size]byte, entry kaggle.CPULogEntry) [sha256.Size]byte {
	body, _ := json.Marshal(entry) // ReadLogs already validates each entry.
	return sha256.Sum256(append(previous[:], body...))
}

func (c *Controller) observeManagedJobLogs(ctx context.Context, source ManagedLogSource, owner ManagedSession, previous managedJobLogState, known bool) managedJobLogState {
	base := managedJobLogBase(owner)
	operation, cancel := context.WithTimeout(ctx, ManagedLogTimeout)
	defer cancel()
	transfer, release, err := c.BeginArtifactTransfer(operation, "")
	if err != nil {
		base.Event, base.Reason = "job_log_gap", "transfer_unavailable"
		writeJobLog(base)
		return previous
	}
	defer release()
	provider, err := source(transfer, managedOwnerCopy(owner))
	if err != nil || provider == nil {
		base.Event, base.Reason = "job_log_gap", "source_unavailable"
		writeJobLog(base)
		return previous
	}
	var entries []kaggle.CPULogEntry
	written := 0
	end, readErr := provider.ReadLogs(transfer, *owner.Execution, func(entry kaggle.CPULogEntry) error {
		event := base
		event.Stream, event.ProviderTime, event.Data = entry.StreamName, entry.Time, entry.Data
		// Reserve the longest fractional timestamp before enforcing encoded limits.
		event.ReceivedAt = time.Date(2000, 1, 1, 0, 0, 0, 999999999, time.UTC)
		body, err := json.Marshal(event)
		if err != nil || len(entries) == jobLogSnapshotEntries || len(body)+1 > MaxManagedLogRecordBytes || written+len(body)+1 > MaxManagedLogBytes-MaxManagedLogRecordBytes {
			return errJobLogSnapshotBound
		}
		written += len(body) + 1
		entries = append(entries, entry)
		return nil
	})
	if readErr == errJobLogSnapshotBound {
		end, readErr = "byte_limit", nil
	} else if operation.Err() == context.DeadlineExceeded && managedLogOnlyDeadline(readErr) {
		end, readErr = "time_limit", nil
	}
	// Compare the whole old prefix before suppressing it. This preserves repeated
	// identical records within one snapshot without a growing fingerprint store.
	var digest, prefix [sha256.Size]byte
	for i, entry := range entries {
		digest = jobLogDigest(digest, entry)
		if i+1 == previous.count {
			prefix = digest
		}
	}
	skip := 0
	if known && previous.count <= len(entries) && prefix == previous.digest {
		skip = previous.count
	} else if known && (len(entries) > 0 || readErr == nil && end != "time_limit") {
		event := base
		event.Event, event.Reason = "job_log_gap", "history_reset_replay"
		writeJobLog(event)
	} else if !known {
		event := base
		event.Event, event.Reason = "job_log_observation", "initial_snapshot_replay_possible"
		writeJobLog(event)
	}
	for _, entry := range entries[skip:] {
		event := base
		event.Stream, event.ProviderTime, event.Data = entry.StreamName, entry.Time, entry.Data
		writeJobLog(event)
	}
	terminal := base
	terminal.Event, terminal.Reason = "job_log_observation", end
	if readErr != nil {
		terminal.Event, terminal.Reason = "job_log_gap", "provider_error"
		var remote *kaggle.CPUHTTPError
		if errors.As(readErr, &remote) {
			terminal.HTTPStatus = remote.Status
		}
	} else if end == "byte_limit" || end == "time_limit" {
		terminal.Event = "job_log_gap"
	}
	writeJobLog(terminal)
	// A failed empty observation must not forget a usable prior prefix. An
	// explicit complete empty snapshot does reset it (history changed/truncated).
	if len(entries) == 0 && (readErr != nil || end == "time_limit") {
		return previous
	}
	return managedJobLogState{count: len(entries), digest: digest, final: readErr == nil && owner.Phase == ManagedClosed}
}
