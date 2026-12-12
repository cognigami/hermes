package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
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

var errManagedLogOutputBound = errors.New("managed log output bound")

func managedLogOnlyDeadline(err error) bool {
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
			if !managedLogOnlyDeadline(child) {
				return false
			}
		}
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		return managedLogOnlyDeadline(wrapped.Unwrap())
	}
	return err == context.DeadlineExceeded
}

// Called only from serveHTTP AFTER its normal mTLS authentication.
func (c *Controller) managedLogsRoute(w http.ResponseWriter, r *http.Request, operator bool, source ManagedLogSource) bool {
	const prefix = "/v1/managed-sessions/"
	if !strings.HasPrefix(r.URL.Path, prefix) || !strings.HasSuffix(r.URL.Path, "/logs") {
		return false
	}
	if !operator {
		http.Error(w, "operator required", http.StatusForbidden)
		return true
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return true
	}
	id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, prefix), "/logs")
	if id == "" || len(id) > 256 || strings.ContainsAny(id, "/\x00\r\n") {
		http.Error(w, "one managed owner required", http.StatusBadRequest)
		return true
	}
	if source == nil {
		http.Error(w, "managed logs unavailable", http.StatusServiceUnavailable)
		return true
	}
	operation, cancel := context.WithTimeout(r.Context(), ManagedLogTimeout)
	defer cancel()
	ctx, release, err := c.BeginArtifactTransfer(operation, "")
	if err != nil {
		http.Error(w, "managed logs unavailable", http.StatusServiceUnavailable)
		return true
	}
	defer release()
	deadline, _ := operation.Deadline()
	response := http.NewResponseController(w)
	if err = response.SetWriteDeadline(deadline.Add(5 * time.Second)); err != nil {
		http.Error(w, "managed log streaming unavailable", http.StatusInternalServerError)
		return true
	}
	interrupted := make(chan struct{})
	stopIO := context.AfterFunc(ctx, func() {
		defer close(interrupted)
		// Keep the original five-second terminal-frame grace only for our own
		// observation cutoff, never a disconnected caller or controller stop.
		if operation.Err() == context.DeadlineExceeded && r.Context().Err() == nil && c.lifetime.Err() == nil {
			return
		}
		_ = response.SetWriteDeadline(time.Now())
	})
	defer func() {
		if !stopIO() {
			<-interrupted
		}
	}()
	owner, err := c.managedLogOwner(ctx, id)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, sql.ErrNoRows) {
			status = http.StatusNotFound
		} else if errors.Is(err, ErrManagedUnavailable) {
			status = http.StatusServiceUnavailable
		}
		http.Error(w, "managed log owner unavailable", status)
		return true
	}
	if ctx.Err() != nil {
		return true
	}
	exact := *owner.Execution
	provider, err := source(ctx, managedOwnerCopy(owner))
	if err != nil || provider == nil {
		status := http.StatusInternalServerError
		if provider == nil && err == nil || errors.Is(err, ErrManagedUnavailable) {
			status = http.StatusServiceUnavailable
		}
		http.Error(w, "managed log source unavailable", status)
		return true
	}
	written := 0
	started := false
	writeEvent := func(event ManagedLogEvent, terminal bool) error {
		if err := event.Validate(); err != nil {
			if !terminal {
				return errManagedLogOutputBound
			}
			return err
		}
		body, err := json.Marshal(event)
		if err != nil {
			return err
		}
		body = append(body, '\n')
		ceiling := MaxManagedLogBytes
		if !terminal {
			ceiling -= MaxManagedLogRecordBytes
		}
		if written+len(body) > ceiling {
			return errManagedLogOutputBound
		}
		if !started {
			w.Header().Set("Content-Type", "application/x-ndjson")
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(http.StatusOK)
			started = true
		}
		n, err := w.Write(body)
		written += n
		if err != nil {
			return err
		}
		if n != len(body) {
			return errors.New("managed log write incomplete")
		}
		return response.Flush()
	}
	end, err := provider.ReadLogs(ctx, exact, func(entry kaggle.CPULogEntry) error {
		return writeEvent(ManagedLogEvent{SchemaVersion: contracts.Version, OwnerID: id, Type: "log", Log: &entry}, false)
	})
	terminal := ManagedLogEvent{SchemaVersion: contracts.Version, OwnerID: id, Type: "end", Reason: end}
	if err == errManagedLogOutputBound {
		terminal.Reason = "byte_limit"
	} else if operation.Err() == context.DeadlineExceeded && managedLogOnlyDeadline(err) {
		terminal.Reason = "time_limit"
	} else if err != nil {
		terminal.Type, terminal.Reason = "error", "provider_error"
		var protocol *kaggle.CPULogProtocolError
		if errors.As(err, &protocol) {
			terminal.Reason = "protocol_error"
		}
		var remote *kaggle.CPUHTTPError
		if errors.As(err, &remote) {
			terminal.HTTPStatus = remote.Status
		}
	}
	// A failed terminal write leaves an incomplete response. The operator client
	// must reject bare EOF; no late http.Error can be mixed into private NDJSON.
	_ = writeEvent(terminal, true)
	return true
}
