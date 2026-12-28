package controller

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// This read-only projection uses the original source, not current rendering or
// setup. No claim, input checkpoint, provider observation or owner mutation is
// needed to establish the immutable archive/publication binding.
func (c *Controller) managedOutputArchiveOwner(ctx context.Context, action contracts.DownloadAction) (ManagedSession, kaggle.CPUSourceBinding, error) {
	var empty kaggle.CPUSourceBinding
	owner, err := c.managedLogOwner(ctx, action.OwnerID)
	if err != nil {
		return owner, empty, err
	}
	exact := owner.Execution
	if owner.BundleID != action.BundleID || owner.BundleDigest != action.BundleDigest || owner.PreparedSource.Digest != action.PreparedSourceDigest || exact.Owner != action.ExecutionOwner || exact.Slug != action.ExecutionSlug || exact.Version != action.ExecutionVersion || exact.Private != action.ExecutionPrivate {
		return owner, empty, ErrManagedInvalid
	}
	binding, err := c.managedCPUOriginalSourceBinding(ctx, owner)
	return owner, binding, err
}

// Operator-only explicit retrieval. The existing frozen read-only CPU client
// supplies authentication; the browser NotebookURL never chooses a version.
func (c *Controller) managedOutputArchiveRoute(w http.ResponseWriter, r *http.Request, operator bool, source ManagedLogSource) bool {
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
	ctx, release, err := c.BeginArtifactTransfer(operation, "")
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
	owner, binding, err := c.managedOutputArchiveOwner(ctx, request.Action)
	if err != nil {
		http.Error(w, "original output archive binding unavailable", http.StatusConflict)
		return true
	}
	provider, err := source(ctx, managedOwnerCopy(owner))
	if err != nil || provider == nil {
		http.Error(w, "original output archive source unavailable", http.StatusServiceUnavailable)
		return true
	}
	body, err := provider.OpenOutputArchive(ctx, *owner.Execution, request.Limits.MaxArchiveBytes)
	if err != nil {
		http.Error(w, "original output archive download unavailable", http.StatusBadGateway)
		return true
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set(contracts.OutputArchivePrefixHeader, binding.PublicationPrefix)
	if binding.MemoryDiagnosticsVersion == contracts.MemoryDiagnosticsVersion {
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
