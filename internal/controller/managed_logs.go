package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

const MaxManagedLogRecordBytes = contracts.MaxMessageBytes
const MaxManagedLogBytes = contracts.MaxMetadataBytes
const ManagedLogTimeout = 60 * time.Second

// ManagedLogSource supplies the read-only CPU client for explicit logs and output
// archive retrieval using frozen controller-local configuration. It must not
// claim/advance an owner, stage input, publish/pin source or discover credentials.
type ManagedLogSource func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error)

type ManagedLogEvent struct {
	SchemaVersion int                 `json:"schema_version"`
	OwnerID       string              `json:"owner_id"`
	Type          string              `json:"type"`
	Log           *kaggle.CPULogEntry `json:"log,omitempty"`
	Reason        string              `json:"reason,omitempty"`
	HTTPStatus    int                 `json:"http_status,omitempty"`
}

// Validate is shared by the producer and operator client. The encoded record
// bound includes its NDJSON newline; private log text is not an error message.
func (event ManagedLogEvent) Validate() error {
	if event.SchemaVersion != contracts.Version || event.OwnerID == "" || len(event.OwnerID) > 256 || !utf8.ValidString(event.OwnerID) || strings.ContainsAny(event.OwnerID, "/\x00\r\n") {
		return errors.New("invalid managed log event identity")
	}
	switch event.Type {
	case "log":
		if event.Log == nil || event.Reason != "" || event.HTTPStatus != 0 || !utf8.ValidString(event.Log.Data) || !utf8.ValidString(event.Log.StreamName) || event.Log.Time != nil && !json.Valid(event.Log.Time) {
			return errors.New("invalid managed log record")
		}
	case "end":
		if event.Log != nil || event.HTTPStatus != 0 {
			return errors.New("invalid managed log end")
		}
		switch event.Reason {
		case "end_of_log", "eof", "byte_limit", "time_limit":
		default:
			return errors.New("invalid managed log end reason")
		}
	case "error":
		if event.Log != nil || event.Reason != "provider_error" && event.Reason != "protocol_error" || event.HTTPStatus != 0 && (event.HTTPStatus < 100 || event.HTTPStatus > 599) {
			return errors.New("invalid managed log error")
		}
	default:
		return errors.New("invalid managed log event type")
	}
	body, err := json.Marshal(event)
	if err != nil || len(body)+1 > MaxManagedLogRecordBytes {
		return errors.New("managed log encoded record exceeds bound")
	}
	return nil
}

// Only existing immutable metadata and the previously verified execution are
// used. Source/input payloads and protected upload capabilities are not read.
func (c *Controller) managedLogOwner(ctx context.Context, id string) (ManagedSession, error) {
	var empty ManagedSession
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	owner, err := managedLoad(tx, id)
	if err != nil {
		return empty, err
	}
	if owner.ProviderKind != fixedCPUPlannedKind || owner.Execution == nil || owner.Execution.Validate() != nil || owner.Input == nil || owner.Input.Validate() != nil || owner.PreparedSource == nil || owner.PreparedSource.Size < 1 || owner.PreparedSource.Size > kaggle.MaxPreparedSourceBytes || owner.StageKey == "" || owner.SubmissionKey == "" {
		return empty, ErrManagedUnavailable
	}
	if err = artifactExists(tx, *owner.PreparedSource); err != nil {
		return empty, err
	}
	var body []byte
	if err = tx.QueryRow("SELECT manifest FROM finite_exports WHERE bundle_id=? AND digest=?", owner.BundleID, owner.BundleDigest).Scan(&body); err != nil {
		return empty, err
	}
	var envelope contracts.FiniteBundleEnvelope
	if err = contracts.Decode(bytes.NewReader(body), &envelope); err != nil {
		return empty, err
	}
	plan := kaggle.StagePlan{Key: owner.StageKey, Bundle: envelope, WorkersPerSession: owner.WorkersPerSession}
	if err = kaggle.ValidateCPUStagePlan(plan); err != nil {
		return empty, err
	}
	if envelope.BundleDigest != owner.BundleDigest || envelope.Bundle.BundleID != owner.BundleID || envelope.Bundle.KaggleCPU.OwnerID != owner.ID {
		return empty, ErrManagedInvalid
	}
	return managedOwnerCopy(owner), nil
}

// ManagedLogOnlyDeadline recognizes only the observation deadline, never an
// independent Close/protocol failure or mixed cancellation. HTTP and the
// background observer share this controller-owned origin classifier.
func ManagedLogOnlyDeadline(err error) bool {
	if err == nil {
		return false
	}
	// Cleanup/protocol provenance remains independent even if its cause happens
	// to be DeadlineExceeded too; it cannot authorize a normal time-limit end.
	switch err.(type) {
	case *kaggle.CPUResponseCloseError, *kaggle.CPULogProtocolError:
		return false
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !ManagedLogOnlyDeadline(child) {
				return false
			}
		}
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		return ManagedLogOnlyDeadline(wrapped.Unwrap())
	}
	return err == context.DeadlineExceeded
}
