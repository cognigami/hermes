package agent

import (
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// A closed selection can recover only the one outstanding grant, never discover
// another unit or change the recorded candidate/grant prefix. Replay of a
// completed selection needs no source payload or manifest to be opened again.
func (r *runner) closedCandidateSelection(proof contracts.NativeTerminationConfirmation) (candidate contracts.Candidate, pending bool, err error) {
	if proof.ClosedManifestPath == "" {
		return candidate, false, nil
	}
	if !r.j.AllocationAdmitted || !r.j.ProcessStarted || validateWorkAllocation(r.j.Work) != nil {
		return candidate, false, errors.New("closed result requires original admitted allocation")
	}
	n := len(r.j.Candidates)
	if r.j.Termination != nil && n == len(r.j.Started) && n > 0 {
		digest, err := contracts.Digest(r.j.Candidates[n-1])
		if err != nil || digest != proof.ClosedCandidateDigest {
			return candidate, false, errors.New("recorded closed result differs from confirmation")
		}
		return r.j.Candidates[n-1], false, nil
	}
	if r.j.FinalSent || len(r.j.Started) != n+1 || n >= len(r.j.Work.Assignment.Units) || r.j.Started[n] != r.j.Work.Assignment.Units[n].UnitID {
		return candidate, false, errors.New("closed result must be the next original outstanding grant")
	}
	for _, dir := range []string{filepath.Join(r.cfg.Root, "work"), filepath.Join(r.cfg.Root, "work", "output")} {
		if err := existingDirectory(dir); err != nil {
			return candidate, false, err
		}
	}
	root, err := os.OpenRoot(filepath.Join(r.cfg.Root, "work", "output"))
	if err != nil {
		return candidate, false, err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	if err := closedRegularPath(root, proof.ClosedManifestPath); err != nil {
		return candidate, false, err
	}
	candidate, err = r.candidateMetadata(root, proof.ClosedManifestPath, r.j.Work.Assignment.Units[n], proof.ClosedCandidateDigest)
	if err != nil {
		return candidate, false, err
	}
	for _, ref := range candidate.Files {
		if err := closedRegularPath(root, ref.Path); err != nil {
			return candidate, false, err
		}
		info, err := root.Lstat(filepath.FromSlash(ref.Path))
		if err != nil {
			return candidate, false, err
		}
		if info.Size() != ref.Artifact.Size || ref.Artifact.Size > r.cfg.MaxArtifactBytes {
			return candidate, false, errors.New("closed result artifact size differs or exceeds bound")
		}
	}
	return candidate, true, nil
}

func closedRegularPath(root *os.Root, path string) error {
	if !contracts.ValidPath(path) {
		return errors.New("invalid closed result path")
	}
	parts := strings.Split(path, "/")
	for i := range parts {
		info, err := root.Lstat(filepath.FromSlash(strings.Join(parts[:i+1], "/")))
		if err != nil {
			return err
		}
		if i < len(parts)-1 {
			if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				return errors.New("closed result path contains a non-directory or symlink")
			}
		} else {
			stat, ok := info.Sys().(*syscall.Stat_t)
			if !info.Mode().IsRegular() || !ok || stat.Nlink != 1 {
				return errors.New("closed result must be an unaliased regular file")
			}
		}
	}
	return nil
}

func (h *host) recoverClosedCandidate(ctx context.Context, r *runner, proof contracts.NativeTerminationConfirmation, candidate contracts.Candidate) error {
	query := url.Values{"session": {proof.SessionID}, "assignment": {proof.AssignmentID}}
	var budget contracts.HostBudget
	if err := r.cfg.Client.Do(ctx, "GET", "/v1/worker-budget?"+query.Encode(), nil, &budget); err != nil {
		return err
	}
	original := r.j.Work.Budget
	if validateBudget(budget) != nil || budget.Approval.WorkerID != proof.WorkerID || budget.Approval.HostID != original.Approval.HostID || budget.PolicyRevision < original.PolicyRevision {
		return errors.New("current original-host storage approval unavailable")
	}
	manager, err := newAdmission(h.cfg.Root, h.spool, budget)
	if err != nil {
		return err
	}
	// Register bookkeeping only, not execution admission. Every indexed owner
	// remains charged, including uncertain/nonselected siblings and closed bytes.
	var active, inputs []string
	for id, other := range h.active {
		if err := manager.register(other.j); err != nil {
			return err
		}
		active = append(active, id)
		inputs = append(inputs, manager.entries[id].inputKeys...)
	}
	if err := r.trackWorktree(); err != nil {
		return err
	}
	charges := make([]spoolCharge, 0, len(candidate.Files)+1)
	for _, ref := range candidate.Files {
		charges = append(charges, spoolCharge{key: "blob/" + ref.Artifact.Digest, size: ref.Artifact.Size})
	}
	// Candidate persistence must fit too, not only its blobs. Reserve the exact
	// next journal bytes without exposing the candidate to the delivery loop.
	next := r.j
	next.Candidates = append(append([]contracts.Candidate(nil), r.j.Candidates...), candidate)
	body, err := json.Marshal(next)
	if err != nil {
		return err
	}
	relative, err := h.spool.relative(filepath.Join(r.cfg.Root, "journal.json"))
	if err != nil {
		return err
	}
	charges = append(charges, spoolCharge{key: spoolKey(relative), size: int64(len(body))})
	manager.mu.Lock()
	err = h.spool.reserve(ctx, proof.AssignmentID, charges, active, inputs, func(snapshot spoolSnapshot) error {
		if snapshot.OwnedBytes[proof.AssignmentID] > r.j.Work.Assignment.Allocation.Resources.SpoolBytes {
			return errors.New("closed result exceeds original owner spool allocation")
		}
		capacity, err := manager.capacity()
		if err != nil {
			return err
		}
		fits, err := manager.fitsCapacityLocked(proof.AssignmentID, capacity, snapshot, true)
		if err != nil {
			return err
		}
		if !fits {
			return errors.New("closed result awaits approved shared storage or physical capacity")
		}
		return nil
	})
	manager.mu.Unlock()
	if err != nil {
		return err
	}
	// No execution manager is installed. All exact blob/journal charges have
	// already been reserved atomically. Recheck the decoded digest before the
	// existing collect loop can stream a single incoming byte.
	collected, err := r.collectExpected(ctx, filepath.Join(r.cfg.Root, "work", "output"), proof.ClosedManifestPath, r.j.Work.Assignment.Units[len(r.j.Candidates)], proof.ClosedCandidateDigest)
	if err != nil {
		return err
	}
	return r.persistCandidate(collected)
}
