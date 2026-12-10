package controller

import (
	"bytes"
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"hermes/internal/contracts"
)

const preparationCancelTimeout = 30 * time.Second

// Causes are retained for errors.Is/As, never interpolated: a transport error can
// contain the original private capability URL. Callers must not log unwrapped causes.
type preparationCancelError struct {
	reason string
	cause  error
}

func (e *preparationCancelError) Error() string { return e.reason }
func (e *preparationCancelError) Unwrap() error { return e.cause }

func preparationCancelFailure(reason string, cause error) error {
	return &preparationCancelError{reason: reason, cause: cause}
}

// CancelPreparationUpload is a separate, explicitly approved DELETE of one
// retained original upload. It neither advances preparation nor retires an owner.
func CancelPreparationUpload(ctx context.Context, root string, request contracts.PreparationCancelRequest) (contracts.PreparationCancelResult, error) {
	// A fresh non-reusing transport avoids net/http's automatic retry of an
	// idempotent DELETE on a previously used connection. No API credentials,
	// proxy credentials, cookies, HTTP/2 connection retries or redirects apply.
	transport := &http.Transport{
		DialContext:            (&net.Dialer{Timeout: preparationCancelTimeout}).DialContext,
		TLSHandshakeTimeout:    preparationCancelTimeout,
		ResponseHeaderTimeout:  preparationCancelTimeout,
		DisableKeepAlives:      true,
		TLSNextProto:           map[string]func(string, *tls.Conn) http.RoundTripper{},
		MaxResponseHeaderBytes: 64 << 10,
	}
	defer transport.CloseIdleConnections()
	return cancelPreparationUpload(ctx, root, request, &http.Client{Transport: transport})
}

// The client seam is private and only used by synthetic tests. It cannot widen
// the approved origin or choose a different URL at the operator interface.
func cancelPreparationUpload(ctx context.Context, root string, request contracts.PreparationCancelRequest, client *http.Client) (result contracts.PreparationCancelResult, resultErr error) {
	if err := request.Validate(); err != nil {
		return result, preparationCancelFailure("invalid preparation upload cancellation request", err)
	}
	if err := ctx.Err(); err != nil {
		return result, preparationCancelFailure("preparation upload cancellation canceled", err)
	}
	recovery, err := openPreparationRecovery(root, true)
	if err != nil {
		return result, preparationCancelFailure("preparation upload cancellation authority unavailable", err)
	}
	defer func() {
		if err := recovery.Close(); err != nil {
			resultErr = errors.Join(resultErr, preparationCancelFailure("preparation upload cancellation authority close failed", err))
		}
	}()
	return recovery.c.cancelPreparationUpload(ctx, request, client)
}

func preparationCancelPrincipal(owner string, index int) string {
	return "preparation-upload-cancel:" + owner + ":" + strconv.Itoa(index)
}

func (c *Controller) cancelPreparationUpload(ctx context.Context, request contracts.PreparationCancelRequest, client *http.Client) (result contracts.PreparationCancelResult, resultErr error) {
	if err := request.Validate(); err != nil {
		return result, preparationCancelFailure("invalid preparation upload cancellation request", err)
	}
	principal := preparationCancelPrincipal(request.OwnerID, *request.UploadIndex)
	digest := contracts.Hash(encoded(request))
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return result, preparationCancelFailure("preparation upload cancellation metadata unavailable", err)
	}
	defer tx.Rollback()
	// Replay precedes current owner phase/token validation. Retirement cannot
	// turn an old intent into permission to send the same DELETE again.
	var priorID, priorDigest string
	var outcome []byte
	err = tx.QueryRowContext(ctx, "SELECT id,body_digest,CASE WHEN length(outcome)<=? THEN outcome ELSE NULL END FROM requests WHERE principal=? ORDER BY id LIMIT 1", contracts.MaxMetadataBytes, principal).Scan(&priorID, &priorDigest, &outcome)
	if err == nil {
		if priorID != request.RequestID || priorDigest != digest {
			return result, preparationCancelFailure("original upload cancellation already recorded with another request", nil)
		}
		var retained contracts.PreparationCancelResult
		if outcome == nil || contracts.Decode(bytes.NewReader(outcome), &retained) != nil || retained.SchemaVersion != 1 || retained.RequestID != request.RequestID || retained.OwnerID != request.OwnerID || retained.UploadIndex != *request.UploadIndex || retained.Method != http.MethodDelete {
			return result, preparationCancelFailure("retained upload cancellation receipt invalid", nil)
		}
		switch retained.State {
		case "intent":
			retained.State, retained.RemoteEffectUncertain, retained.ReasonCode = "uncertain", true, "prior_intent_unresolved"
		case "acknowledged", "uncertain":
		default:
			return result, preparationCancelFailure("retained upload cancellation state invalid", nil)
		}
		if retained.State == "uncertain" {
			return retained, preparationCancelFailure("original upload cancellation remains uncertain; no retry permitted", nil)
		}
		return retained, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return result, preparationCancelFailure("preparation upload cancellation receipt unavailable", err)
	}
	snapshot, err := readPreparationSnapshot(tx, request.OwnerID)
	if err != nil {
		return result, preparationCancelFailure("original preparation snapshot unavailable", err)
	}
	if !snapshot.view.CanRetire || snapshot.view.InspectionToken != request.ExpectedInspectionToken {
		return result, preparationCancelFailure("original preparation proof or inspection token rejected", nil)
	}
	if snapshot.checkpoint == nil || *request.UploadIndex < 0 || *request.UploadIndex >= len(snapshot.checkpoint.Uploads) || *request.UploadIndex >= len(snapshot.manifest.Files) {
		return result, preparationCancelFailure("original preparation upload unavailable", nil)
	}
	upload := snapshot.checkpoint.Uploads[*request.UploadIndex]
	if !upload.Started || upload.Complete || upload.Token == "" || upload.CreateURL == "" {
		return result, preparationCancelFailure("original incomplete upload handle required", nil)
	}
	if err := preparationCancelOrigin(upload.CreateURL, request.ExpectedOrigin); err != nil {
		return result, err
	}
	if client == nil {
		return result, preparationCancelFailure("upload cancellation transport unavailable", nil)
	}
	intent := contracts.PreparationCancelResult{
		SchemaVersion: 1, RequestID: request.RequestID, OwnerID: request.OwnerID,
		UploadIndex: *request.UploadIndex, Method: http.MethodDelete,
		UploadDigest: snapshot.manifest.Files[*request.UploadIndex].Artifact.Digest,
		State:        "intent", RemoteEffectUncertain: true,
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO requests(principal,id,body_digest,outcome) VALUES(?,?,?,?)", principal, request.RequestID, digest, encoded(intent)); err != nil {
		return result, preparationCancelFailure("upload cancellation intent could not be recorded", err)
	}
	result = intent
	if err = c.commit(tx, "preparation-upload-cancel-intent"); err != nil {
		return result, preparationCancelFailure("upload cancellation intent commit failed", err)
	}
	// There is no SQL transaction across network IO. A committed intent remains
	// consumed even if cancellation happens before the first byte is sent.
	result.State = "uncertain"
	result.HTTPStatus, result.CancellationAcknowledged, result.ReasonCode, resultErr = preparationCancelOnce(ctx, client, upload.CreateURL)
	if result.CancellationAcknowledged {
		result.State, result.RemoteEffectUncertain = "acknowledged", false
	}
	// A late caller cancellation cannot erase the observed safe outcome. This
	// short independent context owns metadata completion, not another DELETE.
	metadataCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	finish, err := c.db.BeginTx(metadataCtx, nil)
	if err == nil {
		defer finish.Rollback()
		var updated sql.Result
		updated, err = finish.ExecContext(metadataCtx, "UPDATE requests SET outcome=? WHERE principal=? AND id=? AND body_digest=?", encoded(result), principal, request.RequestID, digest)
		if err == nil {
			var count int64
			count, err = updated.RowsAffected()
			if err == nil && count != 1 {
				err = errors.New("original cancellation intent disappeared")
			}
		}
		if err == nil {
			err = c.commit(finish, "preparation-upload-cancel-finish")
		}
	}
	if err != nil {
		resultErr = errors.Join(resultErr, preparationCancelFailure("upload cancellation outcome commit failed; original intent remains consumed", err))
	}
	return result, resultErr
}

func preparationCancelOrigin(target, expected string) error {
	if expected != "https://www.googleapis.com" && expected != "https://storage.googleapis.com" {
		return preparationCancelFailure("upload cancellation protocol origin unsupported", nil)
	}
	location, err := url.Parse(target)
	if err != nil || location.Scheme != "https" || location.User != nil || location.Fragment != "" || location.Opaque != "" || location.Scheme+"://"+location.Host != expected {
		return preparationCancelFailure("original upload origin differs from explicit approval", err)
	}
	return nil
}

func preparationCancelOnce(ctx context.Context, client *http.Client, target string) (status int, acknowledged bool, reason string, resultErr error) {
	opCtx, cancel := context.WithTimeout(ctx, preparationCancelTimeout)
	defer cancel()
	if err := opCtx.Err(); err != nil {
		return 0, false, "canceled_before_effect", preparationCancelFailure("upload cancellation canceled before effect", err)
	}
	request, err := http.NewRequestWithContext(opCtx, http.MethodDelete, target, nil)
	if err != nil {
		return 0, false, "request_invalid", preparationCancelFailure("upload cancellation request unavailable", err)
	}
	transfer := *client
	transfer.Timeout = preparationCancelTimeout
	transfer.Jar = nil
	transfer.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	response, err := transfer.Do(request)
	if err != nil {
		return 0, false, "transport_uncertain", preparationCancelFailure("upload cancellation transport uncertain", err)
	}
	status = response.StatusCode
	// Never retain or expose provider body bytes. Bound draining so a malformed
	// response cannot keep this one operation open beyond its existing limits.
	read, readErr := io.Copy(io.Discard, io.LimitReader(response.Body, (64<<10)+1))
	closeErr := response.Body.Close()
	if readErr != nil || closeErr != nil || read > 64<<10 || opCtx.Err() != nil {
		return status, false, "response_uncertain", preparationCancelFailure("upload cancellation response uncertain", errors.Join(readErr, closeErr, opCtx.Err()))
	}
	if status != 499 {
		return status, false, "status_unacknowledged", preparationCancelFailure("upload cancellation was not acknowledged; remote effect uncertain", nil)
	}
	return status, true, "", nil
}
