package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"io"
	"math"
	"net/url"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

const cpuOperatorAbandonedPreSubmit = "cpu_operator_abandoned_pre_submit"
const preparationMetadataLimit = 1 << 20

var errPreparationManifestClose = errors.New("preparation manifest metadata cleanup failed")

type preparationRecovery struct {
	c    *Controller
	root *os.Root
	lock *os.File
}

func (p *preparationRecovery) Close() error {
	return errors.Join(p.c.db.Close(), p.lock.Close(), p.root.Close())
}

// Open only existing metadata, under the same authority used by the read-only
// quiescence inspector. Never initialize a controller, store, schema or child.
func openPreparationRecovery(root string, writable bool) (_ *preparationRecovery, resultErr error) {
	fs, lock, err := acquireInspectionRoot(root)
	if err != nil {
		return nil, err
	}
	p := &preparationRecovery{root: fs, lock: lock, c: &Controller{cfg: Config{Root: root}, instance: randomID()}}
	ok := false
	defer func() {
		if !ok {
			if p.c.db != nil {
				resultErr = errors.Join(resultErr, p.c.db.Close())
			}
			resultErr = errors.Join(resultErr, lock.Close(), fs.Close())
		}
	}()
	p.c.db, err = openInspectionDB(root, fs)
	if err != nil {
		return nil, err
	}
	ctx := context.Background()
	tx, err := p.c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, errors.New("controller committed snapshot unavailable")
	}
	_, err = checkInspectionQuiescence(ctx, tx)
	if err == nil {
		err = preparationSchema(ctx, tx)
	}
	if err == nil && writable {
		var active int
		err = tx.QueryRow("SELECT EXISTS(SELECT 1 FROM managed_sessions INDEXED BY managed_active WHERE active_instance!='' LIMIT 1)").Scan(&active)
		if err == nil && active != 0 {
			err = errors.New("managed operation remains active; original recovery required")
		}
	}
	tx.Rollback()
	if err != nil {
		return nil, err
	}
	if writable {
		if err = p.c.db.Close(); err != nil {
			return nil, err
		}
		uri := url.URL{Scheme: "file", Path: filepath.Join(root, "metadata.sqlite")}
		query := url.Values{"mode": {"rw"}, "_pragma": {"foreign_keys(1)", "synchronous(FULL)", "busy_timeout(250)"}}
		uri.RawQuery = query.Encode()
		p.c.db, err = sql.Open("sqlite", uri.String())
		if err != nil {
			return nil, err
		}
		p.c.db.SetMaxOpenConns(1)
		var fk, sync int
		var mode string
		if err = p.c.db.QueryRow("PRAGMA foreign_keys").Scan(&fk); err != nil {
			return nil, err
		}
		if err = p.c.db.QueryRow("PRAGMA synchronous").Scan(&sync); err != nil {
			return nil, err
		}
		if err = p.c.db.QueryRow("PRAGMA journal_mode").Scan(&mode); err != nil {
			return nil, err
		}
		if fk != 1 || sync != 2 || mode != "wal" {
			return nil, errors.New("unsupported SQLite durability settings")
		}
	}
	ok = true
	return p, nil
}

func preparationSchema(ctx context.Context, tx *sql.Tx) error {
	for _, s := range []struct {
		name    string
		columns []string
	}{
		{"managed_sessions", []string{"id:TEXT:0:1", "bundle_digest:TEXT:1:0", "phase:TEXT:1:0", "next_due:INTEGER:1:0", "slot_held:INTEGER:1:0", "active_instance:TEXT:1:0", "operation_revision:INTEGER:1:0", "manifest:BLOB:1:0", "provider_kind:TEXT:1:0", "input_stage:BLOB:0:0", "standing_service:TEXT:1:0", "standing_ordinal:INTEGER:1:0", "standing_config_digest:TEXT:1:0", "standing_approval_digest:TEXT:1:0", "capacity_refused:INTEGER:1:0", "terminal_status:TEXT:1:0", "terminal_observed_at:INTEGER:1:0", "collection_page:BLOB:0:0", "notebook_failure_reason:TEXT:1:0"}},
		{"finite_exports", []string{"revision:INTEGER:0:1", "bundle_id:TEXT:1:0", "worker_id:TEXT:1:0", "session_id:TEXT:1:0", "admission_key:TEXT:1:0", "digest:TEXT:0:0", "manifest:BLOB:1:0", "admission_kind:TEXT:1:0"}},
		{"assignment_unit_charges", []string{"assignment_id:TEXT:1:1", "run_id:TEXT:1:0", "unit_id:TEXT:1:2", "used_at_issue:INTEGER:1:0", "refunded:INTEGER:1:0"}},
		{"ordinary_retry_original_bases", []string{"run_id:TEXT:1:1", "unit_id:TEXT:1:2", "original_base:INTEGER:1:0"}},
		{"ordinary_interrupted_retry_seals", []string{"destination_assignment:TEXT:1:1", "run_id:TEXT:1:0", "unit_id:TEXT:1:2", "source_assignment:TEXT:1:0", "policy_digest:TEXT:1:0", "attempt_limit:INTEGER:1:0", "isolated:INTEGER:1:0", "target_service:TEXT:1:0", "target_configuration_digest:TEXT:1:0"}},
		{"requests", []string{"principal:TEXT:1:1", "id:TEXT:1:2", "body_digest:TEXT:1:0", "outcome:BLOB:1:0"}},
	} {
		if err := inspectionColumns(ctx, tx, s.name, s.columns); err != nil {
			return err
		}
	}
	// Compile every table used by the proof without scanning historical records.
	for _, query := range []string{
		"SELECT id,manifest,receipt,final FROM assignments LIMIT 0",
		"SELECT assignment_id,run_id,unit_id FROM owners LIMIT 0",
		"SELECT assignment_id,run_id,unit_id,rowid FROM members LIMIT 0",
		"SELECT assignment_id,export_revision,assignment_digest FROM finite_members LIMIT 0",
		"SELECT assignment_id FROM execution_reports LIMIT 0",
		"SELECT assignment_id,unit_id FROM resource_failures LIMIT 0",
		"SELECT assignment_id FROM candidates LIMIT 0",
		"SELECT assignment_id,manifest,reconciled FROM terminal_evidence LIMIT 0",
		"SELECT assignment_id,last_grant FROM assignment_controls LIMIT 0",
		"SELECT assignment_id,reconciliation_revision,final_digest,resource_stop_ack FROM finite_member_ack LIMIT 0",
		"SELECT attempts,reason,run_id,unit_id FROM unit_attempts LIMIT 0",
		"SELECT assignment_id,host_id,worker_id,cpu,memory,spool,exclusive,unknown FROM allocation_reservations LIMIT 0",
		"SELECT digest,size FROM artifacts LIMIT 0",
	} {
		rows, err := tx.QueryContext(ctx, query)
		if err != nil {
			return errors.New("unsupported preparation metadata schema")
		}
		rows.Close()
	}
	return nil
}

type preparationSnapshot struct {
	owner      ManagedSession
	checkpoint *kaggle.CPUInputCheckpoint
	manifest   kaggle.CPUInputManifest
	plan       kaggle.StagePlan
	view       contracts.PreparationOwner
}

// Only the original small manifest is read from CAS; application/source/runtime
// bytes are never opened. The protected checkpoint's digest is its authority.
func readPreparationManifest(tx *sql.Tx, ref contracts.Artifact) (m kaggle.CPUInputManifest, resultErr error) {
	if ref.Validate() != nil || ref.MediaType != "application/json" || ref.Size < 1 || ref.Size > preparationMetadataLimit {
		return m, ErrManagedInvalid
	}
	if err := artifactExists(tx, ref); err != nil {
		return m, err
	}
	var seq int
	var name, path string
	if err := tx.QueryRow("SELECT seq,name,file FROM pragma_database_list WHERE name='main'").Scan(&seq, &name, &path); err != nil {
		return m, err
	}
	fs, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return m, ErrManagedInvalid
	}
	defer func() {
		if err := fs.Close(); err != nil {
			resultErr = errors.Join(resultErr, errPreparationManifestClose, err)
		}
	}()
	info, err := fs.Lstat("artifacts")
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return m, ErrManagedInvalid
	}
	file, err := fs.OpenFile("artifacts/"+ref.Digest, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return m, ErrManagedInvalid
	}
	defer func() {
		if err := file.Close(); err != nil {
			resultErr = errors.Join(resultErr, errPreparationManifestClose, err)
		}
	}()
	info, err = file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != ref.Size {
		return m, ErrManagedInvalid
	}
	body, err := io.ReadAll(io.LimitReader(file, ref.Size+1))
	if err != nil || int64(len(body)) != ref.Size || contracts.Hash(body) != ref.Digest {
		return m, ErrManagedInvalid
	}
	if err = contracts.Decode(bytes.NewReader(body), &m); err != nil {
		return m, ErrManagedInvalid
	}
	return m, nil
}

func readPreparationSnapshot(tx *sql.Tx, id string) (preparationSnapshot, error) {
	return readPreparationSnapshotForController(tx, id, "")
}

// A live drained controller may recognize only PRIOR-instance Go ownership as
// stale. Offline callers and current-instance active owners retain their guards.
func readPreparationSnapshotForController(tx *sql.Tx, id, instance string) (preparationSnapshot, error) {
	var s preparationSnapshot
	var ownerBody, checkpointBody, bundleBody []byte
	var phase, kind, active, digest string
	var held bool
	var revision int64
	// CASE bounds allocations before SQLite bytes cross into Go.
	err := tx.QueryRow(`SELECT phase,provider_kind,active_instance,slot_held,operation_revision,bundle_digest,
	 CASE WHEN length(manifest)<=1048576 THEN manifest END,
	 CASE WHEN coalesce(length(input_stage),0)<=1048576 THEN input_stage END
	 FROM managed_sessions WHERE id=?`, id).Scan(&phase, &kind, &active, &held, &revision, &digest, &ownerBody, &checkpointBody)
	if err != nil {
		return s, err
	}
	s.view = contracts.PreparationOwner{OwnerID: id, BundleDigest: digest, Phase: phase, Uploads: []contracts.PreparationUpload{}, Blocker: "original_preparation_metadata_invalid"}
	if kind != fixedCPUPlannedKind {
		return s, ErrManagedInvalid
	}
	if err = contracts.Decode(bytes.NewReader(ownerBody), &s.owner); err != nil {
		return s, nil
	}
	o := s.owner
	if o.ID != id || o.BundleDigest != digest || string(o.Phase) != phase || o.ProviderKind != kind || o.ActiveInstance != active || o.SlotHeld != held || o.OperationRevision != revision {
		return s, nil
	}
	s.view.BundleID = o.BundleID
	s.view.OperationRevision = revision
	s.view.OperationState = "idle"
	if active != "" {
		s.view.OperationState = "recorded_active"
		if instance != "" {
			s.view.OperationState = "prior_instance"
			if active == instance {
				s.view.OperationState = "current_instance"
			}
		}
	}
	if err = tx.QueryRow("SELECT CASE WHEN length(manifest)<=1048576 THEN manifest END FROM finite_exports WHERE bundle_id=? AND digest=? AND admission_kind=?", o.BundleID, o.BundleDigest, fixedCPUKind).Scan(&bundleBody); err != nil {
		return s, nil
	}
	if len(ownerBody)+len(checkpointBody)+len(bundleBody) > preparationMetadataLimit {
		return s, nil
	}
	if err = contracts.Decode(bytes.NewReader(bundleBody), &s.plan.Bundle); err != nil {
		return s, nil
	}
	s.plan.Key = o.StageKey
	s.plan.WorkersPerSession = o.WorkersPerSession
	if kaggle.ValidateCPUStagePlan(s.plan) != nil || s.plan.Bundle.BundleDigest != o.BundleDigest || s.plan.Bundle.Bundle.BundleID != o.BundleID {
		return s, nil
	}
	for _, blob := range s.plan.Bundle.Bundle.Blobs {
		if artifactExists(tx, blob) != nil {
			return s, nil
		}
	}
	identity := (contracts.KaggleCPUPlanRequest{BundleID: o.BundleID}).Identity()
	if o.ID != identity.OwnerID || o.StageKey != o.ID+"-input" || o.SubmissionKey != o.ID+"-execution" || s.plan.Bundle.Bundle.KaggleCPU.OwnerID != o.ID {
		return s, nil
	}
	// Distinguish absent checkpoint from a deliberately oversized one.
	var checkpointLength int
	if err = tx.QueryRow("SELECT coalesce(length(input_stage),0) FROM managed_sessions WHERE id=?", id).Scan(&checkpointLength); err != nil {
		return s, err
	}
	if checkpointLength > preparationMetadataLimit {
		return s, nil
	}
	if checkpointBody != nil {
		var state kaggle.CPUInputCheckpoint
		if contracts.Decode(bytes.NewReader(checkpointBody), &state) != nil {
			return s, nil
		}
		s.manifest, err = readPreparationManifest(tx, state.Manifest)
		if errors.Is(err, errPreparationManifestClose) {
			return s, err
		}
		if err != nil || len(s.manifest.Files) == 0 {
			return s, nil
		}
		if s.manifest.Validate(s.plan, s.manifest.Files[0].Artifact) != nil || state.Validate(s.manifest) != nil {
			return s, nil
		}
		for _, f := range s.manifest.Files {
			if artifactExists(tx, f.Artifact) != nil {
				return s, nil
			}
		}
		s.checkpoint = &state
		s.view.DatasetCreateStarted = state.DatasetCreateStarted
		s.view.CreateAcknowledged = state.CreateAcknowledged
		for i, u := range state.Uploads {
			f := s.manifest.Files[i]
			origin := ""
			if u.CreateURL != "" {
				parsed, _ := url.Parse(u.CreateURL)
				origin = "https://" + parsed.Host
			}
			s.view.Uploads = append(s.view.Uploads, contracts.PreparationUpload{Index: i, Path: f.Path, Digest: f.Artifact.Digest, Size: f.Artifact.Size, Started: u.Started, Complete: u.Complete, HandlePresent: u.Token != "" && u.CreateURL != "", Origin: origin})
		}
	} else if o.Phase != ManagedSealed {
		s.view.Blocker = "original_private_checkpoint_missing"
		return s, nil
	}
	s.view.InspectionToken = contracts.Hash(encoded(struct{ Owner, Bundle, Checkpoint []byte }{ownerBody, bundleBody, checkpointBody}))
	if active != "" && (instance == "" || active == instance) {
		s.view.Blocker = "managed_operation_active"
		return s, nil
	}
	if !cpuBeforeSubmitIntent(o) {
		s.view.Blocker = "not_original_pre_submit"
		return s, nil
	}
	if revision < 0 || revision == math.MaxInt64 {
		return s, nil
	}
	if err = proveCPUUnsubmitted(tx, &o, s.plan); err != nil {
		s.view.Blocker = "original_no_submit_proof_failed"
		return s, nil
	}
	// Offline commands cannot establish/refund a missing legacy charge.
	for _, m := range s.plan.Bundle.Bundle.Members {
		for _, u := range m.Work.Assignment.Units {
			var run string
			var used, refunded int
			if err = tx.QueryRow("SELECT run_id,used_at_issue,refunded FROM assignment_unit_charges WHERE assignment_id=? AND unit_id=?", m.Work.Assignment.AssignmentID, u.UnitID).Scan(&run, &used, &refunded); err != nil || run != m.Work.Assignment.RunID || used < 1 || refunded != 0 {
				s.view.Blocker = "original_unit_charge_missing_or_invalid"
				return s, nil
			}
		}
	}
	if instance != "" {
		if err := preparationTargetChildren(tx, s.owner, s.plan); err != nil {
			s.view.Blocker = "target_child_binding_unproven"
			return s, nil
		}
	}
	s.view.Blocker = ""
	s.view.CanRetire = true
	return s, nil
}

const preparationInventoryQuery = `SELECT id,active_instance,next_due FROM managed_sessions INDEXED BY managed_kind_due
 WHERE provider_kind=? AND phase!='closed' AND (active_instance,next_due,id)>(?,?,?)
 ORDER BY active_instance,next_due,id LIMIT 65`

// Preserve the actual indexed tuple rather than looking up an owner that can
// close or change between pages. This cursor is metadata, not authority.
type preparationCursor struct {
	ActiveInstance string `json:"active_instance"`
	NextDue        int64  `json:"next_due"`
	ID             string `json:"id"`
}

func decodePreparationCursor(after string) (preparationCursor, error) {
	key := preparationCursor{NextDue: math.MinInt64}
	if after == "" {
		return key, nil
	}
	if len(after) > 1024 {
		return key, ErrManagedInvalid
	}
	body, err := base64.RawURLEncoding.Strict().DecodeString(after)
	if err != nil {
		return key, ErrManagedInvalid
	}
	// Pointer fields distinguish omitted fields from legitimate empty/zero keys.
	var wire struct {
		ActiveInstance *string `json:"active_instance"`
		NextDue        *int64  `json:"next_due"`
		ID             *string `json:"id"`
	}
	if contracts.Decode(bytes.NewReader(body), &wire) != nil || wire.ActiveInstance == nil || wire.NextDue == nil || wire.ID == nil || len(*wire.ActiveInstance) > 256 || len(*wire.ID) < 1 || len(*wire.ID) > 256 {
		return key, ErrManagedInvalid
	}
	return preparationCursor{ActiveInstance: *wire.ActiveInstance, NextDue: *wire.NextDue, ID: *wire.ID}, nil
}
func (key preparationCursor) encode() (string, error) {
	if len(key.ActiveInstance) > 256 || len(key.ID) < 1 || len(key.ID) > 256 {
		return "", ErrManagedInvalid
	}
	value := base64.RawURLEncoding.EncodeToString(encoded(key))
	if len(value) > 1024 {
		return "", ErrManagedInvalid
	}
	return value, nil
}

// InspectPreparations seeks the existing partial index in its tuple order;
// neither prior pages nor the remainder of current owners are scanned/sorted.
func InspectPreparations(ctx context.Context, root, ownerID, afterID string) (result contracts.PreparationInventory, resultErr error) {
	result = contracts.PreparationInventory{SchemaVersion: 1, Owners: []contracts.PreparationOwner{}}
	if len(ownerID) > 256 || ownerID != "" && afterID != "" {
		return result, ErrManagedInvalid
	}
	after, err := decodePreparationCursor(afterID)
	if err != nil {
		return result, err
	}
	p, err := openPreparationRecovery(root, false)
	if err != nil {
		return result, err
	}
	defer func() { resultErr = errors.Join(resultErr, p.Close()) }()
	tx, err := p.c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	var keys []preparationCursor
	if ownerID != "" {
		keys = []preparationCursor{{ID: ownerID}}
	} else {
		rows, err := tx.Query(preparationInventoryQuery, fixedCPUPlannedKind, after.ActiveInstance, after.NextDue, after.ID)
		if err != nil {
			return result, err
		}
		for rows.Next() {
			var key preparationCursor
			if err = rows.Scan(&key.ID, &key.ActiveInstance, &key.NextDue); err != nil {
				rows.Close()
				return result, err
			}
			keys = append(keys, key)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return result, err
		}
	}
	previousCursor := ""
	for i, key := range keys {
		if i == 64 {
			result.NextAfter = previousCursor
			break
		}
		cursor, err := key.encode()
		if err != nil {
			return result, err
		}
		if err = ctx.Err(); err != nil {
			return result, err
		}
		s, err := readPreparationSnapshot(tx, key.ID)
		if err != nil {
			return result, err
		}
		result.Owners = append(result.Owners, s.view)
		bounded := result
		bounded.NextAfter = cursor // Reserve cursor bytes before accepting an entry.
		if len(encoded(bounded)) > preparationMetadataLimit {
			result.Owners = result.Owners[:len(result.Owners)-1]
			if len(result.Owners) == 0 {
				return result, errors.New("preparation owner projection exceeds page bound")
			}
			result.NextAfter = previousCursor
			break
		}
		previousCursor = cursor
	}
	return result, nil
}

func RetirePreparation(ctx context.Context, root string, r contracts.PreparationRetireRequest) (result contracts.PreparationRetireResult, resultErr error) {
	if r.ManagedGeneration != "" || r.ManagedRevision != nil {
		return result, ErrManagedInvalid
	}
	if err := r.Validate(); err != nil {
		return result, err
	}
	p, err := openPreparationRecovery(root, true)
	if err != nil {
		return result, err
	}
	defer func() { resultErr = errors.Join(resultErr, p.Close()) }()
	return p.c.retirePreparation(ctx, r)
}
func (c *Controller) retirePreparation(ctx context.Context, r contracts.PreparationRetireRequest) (contracts.PreparationRetireResult, error) {
	var result contracts.PreparationRetireResult
	body, err := c.mutate(ctx, "preparation-retire", r.RequestID, r, func(tx *sql.Tx) (any, error) {
		instance := ""
		if r.ManagedGeneration != "" {
			instance = c.instance
		}
		s, err := readPreparationSnapshotForController(tx, r.OwnerID, instance)
		if err != nil {
			return nil, err
		}
		if !s.view.CanRetire || s.view.InspectionToken != r.ExpectedInspectionToken {
			return nil, ErrManagedInvalid
		}
		if instance != "" && s.owner.ActiveInstance != "" {
			if err = c.recoverOldManagedClaim(tx, fixedCPUPlannedKind, r.OwnerID); err != nil {
				return nil, err
			}
			s.owner, err = managedLoad(tx, r.OwnerID)
			if err != nil {
				return nil, err
			}
		}
		s.owner.ActiveInstance = c.instance
		s.owner.OperationRevision++
		if err = managedSave(tx, s.owner); err != nil {
			return nil, err
		}
		if err = c.retireCPUPreSubmit(tx, &s.owner, s.plan, cpuOperatorAbandonedPreSubmit); err != nil {
			return nil, err
		}
		s.owner.ActiveInstance = ""
		if err = managedSave(tx, s.owner); err != nil {
			return nil, err
		}
		result := contracts.PreparationRetireResult{SchemaVersion: 1, RequestID: r.RequestID, OwnerID: r.OwnerID, BundleID: s.owner.BundleID, BundleDigest: s.owner.BundleDigest, ClosureReason: cpuOperatorAbandonedPreSubmit, RetiredMembers: len(s.plan.Bundle.Bundle.Members)}
		for _, m := range s.plan.Bundle.Bundle.Members {
			result.RefundedUnits += len(m.Work.Assignment.Units)
		}
		return result, nil
	})
	if err != nil {
		return result, err
	}
	err = contracts.Decode(bytes.NewReader(body), &result)
	return result, err
}
