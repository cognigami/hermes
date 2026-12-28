package controller

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"time"
)

var ErrManagedUnavailable = errors.New("managed fake session unavailable")
var ErrManagedInvalid = errors.New("invalid managed session")

const managedSchema = `
CREATE TABLE IF NOT EXISTS managed_sessions(id TEXT PRIMARY KEY,bundle_digest TEXT NOT NULL UNIQUE REFERENCES finite_exports(digest),phase TEXT NOT NULL,next_due INTEGER NOT NULL,slot_held INTEGER NOT NULL,active_instance TEXT NOT NULL,operation_revision INTEGER NOT NULL,manifest BLOB NOT NULL,provider_kind TEXT NOT NULL DEFAULT 'fake-native-darwin',input_stage BLOB);
CREATE INDEX IF NOT EXISTS managed_due ON managed_sessions(active_instance,next_due,id) WHERE phase!='closed' AND phase!='unresolved';
CREATE INDEX IF NOT EXISTS managed_slots ON managed_sessions(slot_held);
CREATE INDEX IF NOT EXISTS managed_active ON managed_sessions(active_instance,id) WHERE active_instance!='';
`

type ManagedConfig struct {
	MaxSessions       int
	WorkersPerSession int
	// Zero retains the historical 64-unit selector bound. This server-local
	// planning limit affects new CPU seals only, never request replay or SDK bytes.
	MaxUnitsPerAssignment int
}

func (cfg ManagedConfig) Validate() error {
	if cfg.MaxSessions < 1 || cfg.MaxSessions > 64 || cfg.WorkersPerSession < 1 || cfg.WorkersPerSession > contracts.MaxFiniteMembers || cfg.MaxUnitsPerAssignment < 0 || cfg.MaxUnitsPerAssignment > 64 {
		return fmt.Errorf("%w: configured session/process limits", ErrManagedInvalid)
	}
	return nil
}

type ManagedPhase string

const (
	ManagedSealed     ManagedPhase = "sealed"
	ManagedStaging    ManagedPhase = "stage_intent"
	ManagedStaged     ManagedPhase = "staged"
	ManagedSubmitting ManagedPhase = "submit_intent"
	ManagedRunning    ManagedPhase = "running"
	ManagedCollecting ManagedPhase = "collecting"
	ManagedUnresolved ManagedPhase = "unresolved"
	ManagedClosed     ManagedPhase = "closed"
)

// Membership/attempts/resources/deadlines remain solely in the finite and
// ordinary assignment tables. Provider identity NEVER replaces agent sessionID.
type ManagedSession struct {
	ID                 string              `json:"id"`
	BundleID           string              `json:"bundle_id"`
	BundleDigest       string              `json:"bundle_digest"`
	ProviderKind       string              `json:"provider_kind"`
	StageKey           string              `json:"stage_key"`
	SubmissionKey      string              `json:"submission_key"`
	WorkersPerSession  int                 `json:"workers_per_session"`
	Phase              ManagedPhase        `json:"phase"`
	Input              *kaggle.Ref         `json:"input,omitempty"`
	Execution          *kaggle.Ref         `json:"execution,omitempty"`
	CandidateExecution *kaggle.Ref         `json:"candidate_execution,omitempty"`
	PreparedSource     *contracts.Artifact `json:"prepared_source,omitempty"`
	ExecutionTerminal  bool                `json:"execution_terminal"`
	SlotHeld           bool                `json:"slot_held"`
	Cursor             string              `json:"cursor"`
	CollectionComplete bool                `json:"collection_complete"`
	ClosureReason      string              `json:"closure_reason,omitempty"`
	NextDue            time.Time           `json:"next_due"`
	LastError          string              `json:"last_error,omitempty"`
	ActiveInstance     string              `json:"active_instance,omitempty"`
	OperationRevision  int64               `json:"operation_revision"`

	// Private row metadata is deliberately excluded from the legacy manifest
	// and GET response. Strict existing clients must see unchanged JSON.
	terminalStatus     kaggle.TerminalStatus
	failureReason      kaggle.NotebookFailureReason
	terminalObservedAt time.Time
	collectionPage     *managedCollectionPage
}

// managedOwnerCopy isolates the four known pointer-valued metadata fields when
// giving callbacks a view or validating a proposed state transition.
func managedOwnerCopy(owner ManagedSession) ManagedSession {
	copy := owner
	copy.collectionPage = cloneManagedCollectionPage(owner.collectionPage)
	if owner.Input != nil {
		value := *owner.Input
		copy.Input = &value
	}
	if owner.Execution != nil {
		value := *owner.Execution
		copy.Execution = &value
	}
	if owner.CandidateExecution != nil {
		value := *owner.CandidateExecution
		copy.CandidateExecution = &value
	}
	if owner.PreparedSource != nil {
		value := *owner.PreparedSource
		copy.PreparedSource = &value
	}
	return copy
}

// Collection code is separately owned. It streams via ordinary bound ingress /
// candidate/final APIs, and checkpoints successful entries through
// SaveManagedCollectionProgress BEFORE attempting a later fallible entry.
type ManagedCollectionProgress struct {
	Cursor     string
	Complete   bool
	RetryAfter time.Duration

	// Only the built-in collector supplies a private page checkpoint. Finish
	// never overwrites this state from a possibly older aggregate result.
	page    *managedCollectionPage
	pageSet bool
}
type ManagedCollectionFunc func(context.Context, ManagedSession, kaggle.Provider) (ManagedCollectionProgress, error)

func (c *Controller) CreateManagedSession(ctx context.Context, cfg ManagedConfig, request contracts.FiniteExportRequest) (ManagedSession, error) {
	var owner ManagedSession
	if e := cfg.Validate(); e != nil {
		return owner, e
	}
	if e := request.Validate(); e != nil {
		return owner, e
	}
	input := struct {
		Request           contracts.FiniteExportRequest
		WorkersPerSession int
	}{request, cfg.WorkersPerSession}
	b, e := c.mutate(ctx, "managed-fake", request.RequestID, input, func(tx *sql.Tx) (any, error) {
		var held int
		if e := tx.QueryRow("SELECT count(*) FROM managed_sessions WHERE slot_held=1 AND provider_kind='fake-native-darwin'").Scan(&held); e != nil {
			return nil, e
		}
		if held >= cfg.MaxSessions {
			return nil, fmt.Errorf("%w: external session slots reserved", ErrManagedUnavailable)
		}
		envelope, e := c.sealFinite(tx, request)
		if e != nil {
			return nil, e
		}
		id := "managed-" + contracts.Hash([]byte(request.BundleID))
		owner := ManagedSession{ID: id, BundleID: request.BundleID, BundleDigest: envelope.BundleDigest, ProviderKind: kaggle.FakeNativeDarwin, StageKey: id + "-input", SubmissionKey: id + "-execution", WorkersPerSession: cfg.WorkersPerSession, Phase: ManagedSealed, SlotHeld: true, NextDue: time.Now().UTC()}
		e = managedInsert(tx, owner)
		return owner, e
	})
	if e != nil {
		return owner, e
	}
	e = contracts.Decode(bytes.NewReader(b), &owner)
	return owner, e
}
func managedInsert(tx *sql.Tx, owner ManagedSession) error {
	_, e := tx.Exec("INSERT INTO managed_sessions(id,bundle_digest,phase,next_due,slot_held,active_instance,operation_revision,manifest,provider_kind) VALUES(?,?,?,?,?,?,?,?,?)", owner.ID, owner.BundleDigest, owner.Phase, owner.NextDue.UnixMilli(), owner.SlotHeld, owner.ActiveInstance, owner.OperationRevision, encoded(owner), owner.ProviderKind)
	return e
}
func managedLoad(tx *sql.Tx, id string) (ManagedSession, error) {
	var owner ManagedSession
	var body, page []byte
	var status, reason string
	var observed int64
	if e := tx.QueryRow("SELECT manifest,terminal_status,terminal_observed_at,collection_page,notebook_failure_reason FROM managed_sessions WHERE id=?", id).Scan(&body, &status, &observed, &page, &reason); e != nil {
		return owner, e
	}
	return decodeManagedSession(body, status, observed, page, reason)
}

func decodeManagedSession(body []byte, status string, observed int64, page []byte, reason string) (owner ManagedSession, err error) {
	if err = contracts.Decode(bytes.NewReader(body), &owner); err != nil {
		return owner, err
	}
	owner.terminalStatus = kaggle.TerminalStatus(status)
	owner.failureReason = kaggle.NotebookFailureReason(reason)
	if observed != 0 {
		owner.terminalObservedAt = time.UnixMilli(observed).UTC()
	}
	if page != nil {
		if len(page) > contracts.MaxMetadataBytes {
			return owner, fmt.Errorf("%w: collection checkpoint size", ErrManagedInvalid)
		}
		owner.collectionPage = new(managedCollectionPage)
		if err = contracts.Decode(bytes.NewReader(page), owner.collectionPage); err != nil {
			return owner, err
		}
	}
	_, err = managedPrivateMetadata(owner)
	return owner, err
}

func managedPrivateMetadata(owner ManagedSession) ([]byte, error) {
	if owner.failureReason != "" && (owner.terminalStatus != kaggle.TerminalError || !owner.failureReason.Valid()) {
		return nil, fmt.Errorf("%w: unqualified notebook failure reason", ErrManagedInvalid)
	}
	if owner.terminalStatus == "" {
		if !owner.terminalObservedAt.IsZero() {
			return nil, fmt.Errorf("%w: terminal time without qualified status", ErrManagedInvalid)
		}
	} else if !owner.terminalStatus.Valid() || !owner.ExecutionTerminal || owner.Execution == nil || owner.terminalObservedAt.IsZero() {
		return nil, fmt.Errorf("%w: unbound terminal observation", ErrManagedInvalid)
	}
	if err := validateManagedCollectionPage(owner.collectionPage, owner.Cursor); err != nil {
		return nil, err
	}
	if owner.collectionPage == nil {
		return nil, nil
	}
	body := encoded(owner.collectionPage)
	if len(body) > contracts.MaxMetadataBytes {
		return nil, fmt.Errorf("%w: collection checkpoint size", ErrManagedInvalid)
	}
	return body, nil
}

func managedSave(tx *sql.Tx, owner ManagedSession) error {
	page, e := managedPrivateMetadata(owner)
	if e != nil {
		return e
	}
	var observed int64
	if !owner.terminalObservedAt.IsZero() {
		observed = owner.terminalObservedAt.UnixMilli()
	}
	_, e = tx.Exec("UPDATE managed_sessions SET phase=?,next_due=?,slot_held=?,active_instance=?,operation_revision=?,manifest=?,terminal_status=?,terminal_observed_at=?,collection_page=?,notebook_failure_reason=? WHERE id=?", owner.Phase, owner.NextDue.UnixMilli(), owner.SlotHeld, owner.ActiveInstance, owner.OperationRevision, encoded(owner), owner.terminalStatus, observed, page, owner.failureReason, owner.ID)
	return e
}
func (c *Controller) ManagedSession(ctx context.Context, id string) (ManagedSession, error) {
	tx, e := c.db.BeginTx(ctx, nil)
	if e != nil {
		return ManagedSession{}, e
	}
	defer tx.Rollback()
	return managedLoad(tx, id)
}
func managedRetry(after time.Duration) time.Time {
	if after < 100*time.Millisecond {
		after = 100 * time.Millisecond
	}
	return time.Now().UTC().Add(after)
}

func (c *Controller) SaveManagedCollectionProgress(ctx context.Context, id string, revision int64, progress ManagedCollectionProgress) (owner ManagedSession, resultErr error) {
	// Keep the original deadline while waiting for the sole metadata connection.
	// A new physical connection's driver-owned Open/PRAGMA initialization may
	// outlast that deadline; check it again before entering the transaction.
	connection, e := c.db.Conn(ctx)
	if e != nil {
		return owner, e
	}
	suspect, invalidated := false, false
	defer func() {
		if invalidated {
			// Only an actual BeginTx/Commit/Rollback ErrBadConn proves that
			// database/sql already invalidated this owned sql.Conn.
			return
		}
		if suspect {
			// A failed driver Commit/Rollback may leave SQLite's transaction
			// active after sql.Tx is done. Never return that lease to the pool.
			err := connection.Raw(func(any) error { return driver.ErrBadConn })
			if err == driver.ErrBadConn {
				// Consume ONLY our intentional discard sentinel. Raw has now
				// invalidated this sql.Conn; a second Close would add ErrConnDone.
				// This proves non-reuse, not physical rollback/close success.
				return
			}
			if err == nil {
				err = errors.New("checkpoint connection discard did not invalidate ownership")
			}
			resultErr = errors.Join(resultErr, err)
		}
		if err := connection.Close(); err != nil {
			resultErr = errors.Join(resultErr, err)
		}
	}()
	if e = ctx.Err(); e != nil {
		return owner, e
	}
	// The pinned SQLite driver uses deferred BEGIN: no read/write lock is
	// acquired here. Own rollback explicitly instead of letting the deadline
	// asynchronously end the transaction between its operations. Queries and
	// updates below still use the original context; the caller retains its
	// existing managed-operation lifetime until this synchronous method returns.
	tx, e := connection.BeginTx(context.WithoutCancel(ctx), nil)
	if e != nil {
		invalidated = errors.Is(e, driver.ErrBadConn)
		return owner, e
	}
	commitAttempted := false
	defer func() {
		if !commitAttempted {
			if err := tx.Rollback(); err != nil {
				suspect = true
				invalidated = errors.Is(err, driver.ErrBadConn)
				resultErr = errors.Join(resultErr, err)
			}
		}
	}()
	if c.testManagedCollectionTx != nil {
		c.testManagedCollectionTx(tx)
	}
	var body, page []byte
	var status, reason string
	var observed int64
	if e = tx.QueryRowContext(ctx, "SELECT manifest,terminal_status,terminal_observed_at,collection_page,notebook_failure_reason FROM managed_sessions WHERE id=?", id).Scan(&body, &status, &observed, &page, &reason); e != nil {
		return owner, e
	}
	if owner, e = decodeManagedSession(body, status, observed, page, reason); e != nil {
		return owner, e
	}
	if owner.ActiveInstance != c.instance || owner.OperationRevision != revision || owner.Phase != ManagedCollecting {
		return owner, fmt.Errorf("%w: stale collection operation", ErrManagedInvalid)
	}
	if len(progress.Cursor) > 4096 || progress.RetryAfter < 0 || progress.Complete && !owner.ExecutionTerminal {
		return owner, fmt.Errorf("%w: invalid collection progress", ErrManagedInvalid)
	}
	if progress.pageSet {
		owner.collectionPage = cloneManagedCollectionPage(progress.page)
	} else if owner.collectionPage != nil && progress.Cursor != owner.Cursor {
		return owner, fmt.Errorf("%w: cursor changed with pending collection page", ErrManagedInvalid)
	}
	owner.Cursor = progress.Cursor
	if progress.Complete && owner.collectionPage != nil {
		return owner, fmt.Errorf("%w: complete collection has pending page", ErrManagedInvalid)
	}
	if page, e = managedPrivateMetadata(owner); e != nil {
		return owner, e
	}
	owner.CollectionComplete = owner.CollectionComplete || progress.Complete
	if due := managedRetry(progress.RetryAfter); due.After(owner.NextDue) {
		owner.NextDue = due
	}
	if _, e = tx.ExecContext(ctx, "UPDATE managed_sessions SET phase=?,next_due=?,slot_held=?,active_instance=?,operation_revision=?,manifest=?,collection_page=? WHERE id=?", owner.Phase, owner.NextDue.UnixMilli(), owner.SlotHeld, owner.ActiveInstance, owner.OperationRevision, encoded(owner), page, owner.ID); e != nil {
		return owner, e
	}
	if c.testCommitBoundary != nil {
		if e = c.testCommitBoundary("managed-collection-checkpoint", false); e != nil {
			return owner, e
		}
	}
	// Cancellation before this admission check rolls back. Commit has no
	// context parameter: cancellation racing after admission can lose to a
	// durable commit. Never relabel a successful commit as a rollback, or claim
	// that driver commit/rollback/fsync has a hard one-second completion bound.
	if e = ctx.Err(); e != nil {
		return owner, e
	}
	commitAttempted = true
	if e = tx.Commit(); e != nil {
		suspect = true
		invalidated = errors.Is(e, driver.ErrBadConn)
		return owner, e
	}
	if c.testCommitBoundary != nil {
		return owner, c.testCommitBoundary("managed-collection-checkpoint", true)
	}
	return owner, nil
}
