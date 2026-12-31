package controllerhttp

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller"
)

// Operator-only explicit retrieval. The existing frozen read-only CPU client
// supplies authentication; the browser NotebookURL never chooses a version.
func (s *server) managedOutputArchiveRoute(w http.ResponseWriter, r *http.Request, operator bool, source controller.ManagedLogSource) bool {
	const prefix, suffix = "/v1/managed-sessions/", "/output-archive"
	if !strings.HasPrefix(r.URL.Path, prefix) || !strings.HasSuffix(r.URL.Path, suffix) {
		return false
	}
	if !operator {
		http.Error(w, "operator required", http.StatusForbidden)
		return true
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return true
	}
	id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, prefix), suffix)
	if id == "" || len(id) > 256 || strings.ContainsAny(id, "/\x00\r\n") || r.URL.RawQuery != "" {
		http.Error(w, "one original managed owner required", http.StatusBadRequest)
		return true
	}
	r.Body = http.MaxBytesReader(w, r.Body, contracts.MaxMetadataBytes)
	var request contracts.OutputArchiveRequest
	if err := contracts.Decode(r.Body, &request); err != nil || request.Validate() != nil || request.Action.OwnerID != id {
		http.Error(w, "invalid original output archive request", http.StatusBadRequest)
		return true
	}
	if source == nil {
		http.Error(w, "original output archive source unavailable", http.StatusServiceUnavailable)
		return true
	}
	operation, cancel := context.WithTimeout(r.Context(), time.Duration(request.Limits.TimeoutSeconds)*time.Second)
	defer cancel()
	ctx, release, err := s.controller.BeginArtifactTransfer(operation, "")
	if err != nil {
		http.Error(w, "output archive transfer unavailable", http.StatusServiceUnavailable)
		return true
	}
	defer release()
	response := http.NewResponseController(w)
	deadline, _ := operation.Deadline()
	if err = response.SetWriteDeadline(deadline); err != nil {
		http.Error(w, "output archive streaming unavailable", http.StatusInternalServerError)
		return true
	}
	interrupted := make(chan struct{})
	stopIO := context.AfterFunc(ctx, func() {
		defer close(interrupted)
		_ = response.SetWriteDeadline(time.Now())
	})
	defer func() {
		if !stopIO() {
			<-interrupted
		}
	}()
	archive, err := s.controller.OpenManagedOutputArchive(ctx, request, source)
	if err != nil {
		status, message := http.StatusBadGateway, "original output archive download unavailable"
		var failure *controller.ManagedOutputArchiveError
		if errors.As(err, &failure) {
			switch failure.Stage {
			case controller.ManagedOutputArchiveBinding:
				status, message = http.StatusConflict, "original output archive binding unavailable"
			case controller.ManagedOutputArchiveSource:
				status, message = http.StatusServiceUnavailable, "original output archive source unavailable"
			}
		}
		http.Error(w, message, status)
		return true
	}
	body := archive.Content
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set(contracts.OutputArchivePrefixHeader, archive.PublicationPrefix)
	if archive.MemoryDiagnosticsVersion == contracts.MemoryDiagnosticsVersion {
		w.Header().Set(contracts.OutputArchiveMemoryVersionHeader, "1")
	}
	w.Header().Set("Trailer", contracts.OutputArchiveCompleteTrailer)
	w.WriteHeader(http.StatusOK)
	_, copyErr := io.CopyBuffer(w, body, make([]byte, 32<<10))
	closeErr := body.Close()
	if errors.Join(copyErr, closeErr, ctx.Err()) != nil {
		// Never finish a clean HTTP stream after a provider Read/Close failure,
		// even if the bytes already happen to form a parseable archive prefix.
		panic(http.ErrAbortHandler)
	}
	w.Header().Set(contracts.OutputArchiveCompleteTrailer, "true")
	return true
}
