package agent

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hermes/internal/artifacts"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"io"
	"net/url"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// NativeRecoveryConfig supplies retained-result delivery/ingestion authority
// only. There is no runtime, execution admission or new-assignment configuration.
type NativeRecoveryConfig struct {
	Root             string
	Client           *controllerclient.Client
	MaxArtifactBytes int64
}

func existingDirectory(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("retained directory must not be a symlink or non-directory")
	}
	return nil
}
func existingMetadata(path string, limit int64) ([]byte, error) {
	file, err := os.OpenFile(path, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errors.Join(errors.New("retained metadata must be a bounded regular file"), file.Close())
	}
	b, err := io.ReadAll(io.LimitReader(file, limit+1))
	if int64(len(b)) > limit {
		err = errors.Join(err, errors.New("retained metadata exceeds size bound"))
	}
	return b, errors.Join(err, file.Close())
}
func lockExistingHost(root string) (*os.File, error) {
	if !filepath.IsAbs(root) {
		return nil, errors.New("absolute existing state root required")
	}
	if err := existingDirectory(root); err != nil {
		return nil, err
	}
	path := filepath.Join(root, "agent.lock")
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("host lock must be an existing regular file")
	}
	lock, err := os.OpenFile(path, os.O_RDWR|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("host authority unavailable: %w", err)
	}
	return lock, nil
}

// readRetainedHost never creates, migrates or retires state. In particular an
// indexed archive of another owner is left indexed until normal host recovery.
// The caller holds the existing host lock throughout inspection and all effects.
func readRetainedHost(root string) (*host, map[string][]byte, error) {
	identityBytes, err := existingMetadata(filepath.Join(root, "identity.json"), contracts.MaxMetadataBytes)
	if err != nil {
		return nil, nil, err
	}
	var identity struct{ Worker, Session string }
	if err = contracts.Decode(bytes.NewReader(identityBytes), &identity); err != nil || identity.Worker == "" || identity.Session == "" {
		return nil, nil, errors.New("host identity missing or invalid")
	}
	if _, err = os.Lstat(filepath.Join(root, "journal.json")); !errors.Is(err, os.ErrNotExist) {
		return nil, nil, errors.New("modern retained inventory required without legacy metadata")
	}
	for _, dir := range []string{"active", "completed"} {
		if err = existingDirectory(filepath.Join(root, dir)); err != nil {
			return nil, nil, err
		}
	}
	b, err := existingMetadata(filepath.Join(root, "active.json"), contracts.MaxMetadataBytes)
	if err != nil {
		return nil, nil, err
	}
	h := &host{cfg: Config{Root: root, WorkerID: identity.Worker, SessionID: identity.Session}, active: map[string]*runner{}}
	if err = contracts.Decode(bytes.NewReader(b), &h.inventory); err != nil || h.inventory.SchemaVersion != 1 || len(h.inventory.Entries) > maxActiveJournals {
		return nil, nil, errors.New("invalid active inventory")
	}
	if h.inventory.Receiving != nil {
		return nil, nil, errors.New("incomplete first receive requires original exact assignment replay")
	}
	if !h.inventory.Reconciled {
		return nil, nil, errors.New("host inventory has not established reconciliation")
	}
	raw := map[string][]byte{}
	known := map[string]bool{}
	for _, entry := range h.inventory.Entries {
		key := contracts.Hash([]byte(entry.AssignmentID))
		if entry.AssignmentID == "" || known[key] {
			return nil, nil, errors.New("duplicate/invalid active identity")
		}
		known[key] = true
		if err = validateExecutionNamespace(root, key); err != nil {
			return nil, nil, err
		}
		dir := h.assignmentRoot(entry.AssignmentID)
		if _, err = os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
			dir = h.completedRoot(entry.AssignmentID)
		}
		if err = existingDirectory(dir); err != nil {
			return nil, nil, err
		}
		b, err = existingMetadata(filepath.Join(dir, "journal.json"), maxPersistedJournalBytes)
		if err != nil {
			return nil, nil, err
		}
		var j journal
		if err = json.Unmarshal(b, &j); err != nil {
			return nil, nil, err
		}
		if err = h.validateEntry(entry, j); err != nil {
			return nil, nil, err
		}
		if err = validateRetainedProgress(j); err != nil {
			return nil, nil, err
		}
		if dir == h.completedRoot(entry.AssignmentID) && !j.FinalSent {
			return nil, nil, errors.New("archive lacks terminal acknowledgment")
		}
		cfg := h.cfg
		cfg.Root = dir
		h.active[entry.AssignmentID] = &runner{cfg: cfg, j: j}
		raw[entry.AssignmentID] = b
	}
	dirs, err := os.ReadDir(filepath.Join(root, "active"))
	if err != nil || len(dirs) > maxActiveJournals {
		return nil, nil, errors.New("active directory unavailable or excessive")
	}
	for _, dir := range dirs {
		if !dir.IsDir() || !known[dir.Name()] {
			return nil, nil, errors.New("unindexed active journal")
		}
	}
	return h, raw, nil
}

func validateRetainedProgress(j journal) error {
	a := j.Work.Assignment
	if a == nil || len(j.Candidates) > len(j.Started) {
		return errors.New("invalid retained candidate inventory")
	}
	for i, candidate := range j.Candidates {
		if err := candidate.Validate(); err != nil {
			return err
		}
		if candidate.AssignmentID != a.AssignmentID || candidate.AttemptID != a.AssignmentID || candidate.UnitID != j.Started[i] || candidate.SpecDigest != a.Units[i].SpecDigest {
			return errors.New("retained candidate is not original grant prefix")
		}
	}
	if j.FinalSent && j.Delivered != len(j.Candidates) {
		return errors.New("terminal journal has undelivered candidates")
	}
	if j.Termination != nil {
		proof := j.Termination
		digest, _ := contracts.Digest(*a)
		if err := proof.Validate(); err != nil {
			return err
		}
		if proof.WorkerID != a.WorkerID || proof.SessionID != a.SessionID || proof.AssignmentID != a.AssignmentID || proof.AssignmentDigest != digest || j.Finite != nil || !j.GateClosed || !j.Quiescent || j.Uncertain {
			return errors.New("contradictory termination confirmation")
		}
		if proof.ClosedManifestPath != "" {
			if !j.AllocationAdmitted || !j.ProcessStarted || len(j.Started) == 0 || len(j.Candidates) < len(j.Started)-1 || j.FinalSent && len(j.Candidates) != len(j.Started) {
				return errors.New("contradictory closed result recovery progress")
			}
			if len(j.Candidates) == len(j.Started) {
				last, err := contracts.Digest(j.Candidates[len(j.Candidates)-1])
				if err != nil || last != proof.ClosedCandidateDigest {
					return errors.New("recorded closed result differs from termination confirmation")
				}
			}
		}
	}
	return nil
}

func existingRecoverySpool(ctx context.Context, h *host) (*spool, error) {
	path := filepath.Join(h.cfg.Root, "spool.sqlite")
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return nil, errors.New("existing initialized spool index required")
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		info, err := os.Lstat(path + suffix)
		if err == nil && !info.Mode().IsRegular() {
			return nil, errors.New("spool index sidecar must be regular")
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	query := url.Values{"mode": {"ro"}, "readonly_shm": {"1"}, "_pragma": {"query_only(1)", "temp_store(MEMORY)", "busy_timeout(250)"}}
	if info, err := os.Lstat(path + "-journal"); err == nil && info.Size() != 0 {
		return nil, errors.New("spool rollback journal requires normal recovery")
	}
	// Only an absent/empty WAL permits a no-sidecar immutable read. A hot WAL
	// is committed state and must never be hidden by the preflight.
	if info, err := os.Lstat(path + "-wal"); errors.Is(err, os.ErrNotExist) || err == nil && info.Size() == 0 {
		query.Set("immutable", "1")
	}
	dsn := (&url.URL{Scheme: "file", Path: path, RawQuery: query.Encode()}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	var version, initialized int
	err = db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version)
	if err == nil {
		err = db.QueryRowContext(ctx, "SELECT initialized FROM spool_meta WHERE id=1").Scan(&initialized)
	}
	// openSpool's normal schema setup may repair missing tables. Recovery must
	// reject an incomplete existing ledger instead of initializing any part.
	for _, table := range []struct{ name, columns string }{
		{"spool_meta", "id,total,revision,initialized"},
		{"spool_owners", "owner,bytes"},
		{"spool_files", "key,size,owner,verified"},
	} {
		if err != nil {
			break
		}
		var kind string
		err = db.QueryRowContext(ctx, "SELECT type FROM sqlite_schema WHERE name=?", table.name).Scan(&kind)
		if err != nil {
			break
		}
		if kind != "table" {
			err = errors.New("existing spool schema requires ordinary tables")
			break
		}
		var rows *sql.Rows
		rows, err = db.QueryContext(ctx, "SELECT "+table.columns+" FROM "+table.name+" LIMIT 0")
		if err == nil {
			err = rows.Close()
		}
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		return nil, err
	}
	if version != 1 || initialized != 1 {
		return nil, errors.New("existing initialized spool index required")
	}
	owners := map[string]string{}
	for _, entry := range h.inventory.Entries {
		owners[contracts.Hash([]byte(entry.AssignmentID))] = entry.AssignmentID
	}
	return openSpool(h.cfg.Root, h.store, owners)
}

func recoveryResult(r *runner, archived bool) contracts.NativeRecoveryResult {
	proof := r.j.Termination
	final := r.finalSnapshotLocked()
	return contracts.NativeRecoveryResult{SchemaVersion: 1, RequestID: proof.RequestID, WorkerID: proof.WorkerID, SessionID: proof.SessionID, AssignmentID: proof.AssignmentID, AssignmentDigest: proof.AssignmentDigest, EvidenceKind: proof.EvidenceKind, FinalAcknowledged: r.j.FinalSent, Archived: archived, Candidates: len(r.j.Candidates), Delivered: r.j.Delivered, Completed: len(final.Completed), Interrupted: len(final.Interrupted), NeverStarted: len(final.NeverStarted)}
}

// RecoverTerminated consumes explicit external termination confirmation for one
// original connected owner. It cannot discover termination or launch execution.
// Exact-body replay resumes the same durable proof, delivery and FINAL; it does
// not require the pre-confirmation raw journal digest to remain current.
func RecoverTerminated(ctx context.Context, cfg NativeRecoveryConfig, request contracts.NativeTerminationConfirmation) (result contracts.NativeRecoveryResult, resultErr error) {
	if err := request.Validate(); err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if cfg.MaxArtifactBytes <= 0 {
		return result, errors.New("positive artifact limit required")
	}
	lock, err := lockExistingHost(cfg.Root)
	if err != nil {
		return result, err
	}
	defer func() { resultErr = errors.Join(resultErr, lock.Close()) }()
	h, raw, err := readRetainedHost(cfg.Root)
	if err != nil {
		return result, err
	}
	if h.cfg.WorkerID != request.WorkerID || h.cfg.SessionID != request.SessionID {
		return result, errors.New("original worker/session identity mismatch")
	}
	r := h.active[request.AssignmentID]
	archived := false
	if r == nil {
		// Exact hash lookup only: never enumerate retained terminal history.
		if err = validateExecutionNamespace(cfg.Root, contracts.Hash([]byte(request.AssignmentID))); err != nil {
			return result, err
		}
		dir := h.completedRoot(request.AssignmentID)
		if err = existingDirectory(dir); err != nil {
			return result, err
		}
		b, err := existingMetadata(filepath.Join(dir, "journal.json"), maxPersistedJournalBytes)
		if err != nil {
			return result, err
		}
		var j journal
		if err = json.Unmarshal(b, &j); err != nil {
			return result, err
		}
		if err = h.validateEntry(activeEntry{request.AssignmentID, request.AssignmentDigest}, j); err != nil {
			return result, err
		}
		if err = validateRetainedProgress(j); err != nil {
			return result, err
		}
		r = &runner{j: j}
		archived = true
	} else {
		archived = r.cfg.Root == h.completedRoot(request.AssignmentID)
	}
	a := r.j.Work.Assignment
	digest, _ := contracts.Digest(*a)
	if digest != request.AssignmentDigest || r.j.Finite != nil {
		return result, errors.New("exact original connected assignment required")
	}
	if a.ExecutionClocksOmitted() {
		if r.j.NativeClockAssignmentDigest != digest || validateWorkAllocation(r.j.Work) != nil {
			return result, errors.New("omitted native recovery requires previously attested original connected assignment")
		}
		// Recovery has delivery authority only: restore original request identity
		// for reconciliation without installing admission or registering a host.
		r.cfg.Runtime, r.cfg.Profile = a.Runtime, a.Profile
		r.cfg.HostID = r.j.Work.Budget.Approval.HostID
	}
	proofDurable := r.j.Termination != nil
	if r.j.Termination != nil {
		if *r.j.Termination != request {
			return result, errors.New("termination request conflicts with consumed confirmation")
		}
	} else {
		if archived || r.j.FinalSent || (!r.j.Uncertain && (!r.j.ProcessStarted || r.j.Quiescent && request.ClosedManifestPath == "")) {
			return result, errors.New("retained execution does not require termination confirmation")
		}
		if contracts.Hash(raw[request.AssignmentID]) != request.ExpectedJournalDigest {
			return result, errors.New("stale retained journal digest")
		}
	}
	r.cfg.MaxArtifactBytes = cfg.MaxArtifactBytes
	closedCandidate, salvagePending, err := r.closedCandidateSelection(request)
	if err != nil {
		return result, err
	}
	defer func() {
		if resultErr != nil && proofDurable {
			result = recoveryResult(r, archived)
		}
	}()
	if archived {
		if !r.j.FinalSent || r.j.Termination == nil {
			return result, errors.New("archive lacks confirmed terminal acknowledgment")
		}
		return recoveryResult(r, true), nil
	}
	if err = ctx.Err(); err != nil {
		return result, err
	}
	if cfg.Client == nil || cfg.Client.HTTP == nil {
		return result, errors.New("controller delivery client required")
	}
	// Check retained candidates by metadata before recording proof or contacting
	// the controller. Payloads are opened only by ordinary delivery below.
	if err = existingDirectory(filepath.Join(cfg.Root, "blobs")); err != nil {
		return result, err
	}
	for _, candidate := range r.j.Candidates {
		for _, file := range candidate.Files {
			info, err := os.Lstat(filepath.Join(cfg.Root, "blobs", file.Artifact.Digest))
			if err != nil {
				return result, err
			}
			if !info.Mode().IsRegular() || info.Size() != file.Artifact.Size || file.Artifact.Size > cfg.MaxArtifactBytes {
				return result, errors.New("retained candidate artifact unavailable or inconsistent")
			}
		}
	}
	h.store, err = artifacts.OpenExisting(filepath.Join(cfg.Root, "blobs"), cfg.MaxArtifactBytes)
	if err != nil {
		return result, err
	}
	h.spool, err = existingRecoverySpool(ctx, h)
	if err != nil {
		return result, err
	}
	defer func() { resultErr = errors.Join(resultErr, h.spool.Close()) }()
	r.cfg.Client, r.cfg.MaxArtifactBytes = cfg.Client, cfg.MaxArtifactBytes
	r.store, r.spool = h.store, h.spool
	if err = ctx.Err(); err != nil {
		return result, err
	}
	// The proof, closed gate and positive quiescence are one durable journal
	// replacement. Keep all original Work, grants, candidates and ACK history.
	proof := request
	r.j.Termination = &proof
	r.j.GateClosed, r.j.Quiescent, r.j.Uncertain = true, true, false
	if err = r.save(); err != nil {
		return result, err
	}
	proofDurable = true
	r.terminalPersisted = true
	// Resolve sticky controller uncertainty before receipt/candidate delivery.
	if !r.j.FinalSent {
		if err = r.reportReconciliation(ctx); err != nil {
			return result, err
		}
		if salvagePending {
			if err = h.recoverClosedCandidate(ctx, r, request, closedCandidate); err != nil {
				return result, err
			}
			if err = r.reportReconciliation(ctx); err != nil {
				return result, err
			}
		}
		if err = r.assignment(ctx); err != nil {
			return result, err
		}
	}
	if err = h.retire(r); err != nil {
		return result, err
	}
	archived = true
	return recoveryResult(r, true), nil
}
