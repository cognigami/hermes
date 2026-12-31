package controllerhttp

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
)

var errManagedLogOutputBound = errors.New("managed log output bound")

// Called only from serveHTTP AFTER its normal mTLS authentication.
func (s *server) managedLogsRoute(w http.ResponseWriter, r *http.Request, operator bool, source controller.ManagedLogSource) bool {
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
	operation, cancel := context.WithTimeout(r.Context(), controller.ManagedLogTimeout)
	defer cancel()
	ctx, release, err := s.controller.BeginArtifactTransfer(operation, "")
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
		if operation.Err() == context.DeadlineExceeded && r.Context().Err() == nil && !s.controller.LifetimeCanceled() {
			return
		}
		_ = response.SetWriteDeadline(time.Now())
	})
	defer func() {
		if !stopIO() {
			<-interrupted
		}
	}()
	written := 0
	started := false
	writeEvent := func(event controller.ManagedLogEvent, terminal bool) error {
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
		ceiling := controller.MaxManagedLogBytes
		if !terminal {
			ceiling -= controller.MaxManagedLogRecordBytes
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
	end, err := s.controller.ReadManagedLogs(ctx, id, source, func(entry kaggle.CPULogEntry) error {
		return writeEvent(controller.ManagedLogEvent{SchemaVersion: contracts.Version, OwnerID: id, Type: "log", Log: &entry}, false)
	})
	var preRead *controller.ManagedLogReadError
	if errors.As(err, &preRead) {
		status := http.StatusInternalServerError
		switch preRead.Stage {
		case controller.ManagedLogReadCanceled:
			return true
		case controller.ManagedLogReadOwner:
			if errors.Is(err, sql.ErrNoRows) {
				status = http.StatusNotFound
			} else if errors.Is(err, controller.ErrManagedUnavailable) {
				status = http.StatusServiceUnavailable
			}
			http.Error(w, "managed log owner unavailable", status)
		case controller.ManagedLogReadSource:
			if preRead.Unwrap() == nil || errors.Is(err, controller.ErrManagedUnavailable) {
				status = http.StatusServiceUnavailable
			}
			http.Error(w, "managed log source unavailable", status)
		}
		return true
	}
	terminal := controller.ManagedLogEvent{SchemaVersion: contracts.Version, OwnerID: id, Type: "end", Reason: end}
	if err == errManagedLogOutputBound {
		terminal.Reason = "byte_limit"
	} else if operation.Err() == context.DeadlineExceeded && controller.ManagedLogOnlyDeadline(err) {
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
