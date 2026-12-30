package kaggle

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"time"

	"hermes/internal/contracts"
)

// This is observed wire evidence only. The future staging owner must separately
// qualify protocol semantics before recording upload completion. It is never
// dataset readiness, exact-version evidence or authority to repeat a PUT.
type cpuInputPUTResult struct {
	Status     int
	BytesRead  int64
	RetryAfter time.Duration
	// Diagnostic facts are set at their owning boundaries, not inferred from
	// error text/types. Named-result cleanup updates survive the final return.
	DoError            bool
	EOFQualified       bool
	SourceError        bool
	FileCloseError     bool
	ResponseCloseError bool
}

// putCPUInputBlobOnce takes ownership of one already-authorized immutable
// catalog file, including on validation failure. It sends at most one bounded
// whole-file PUT, with no API authorization, cookie jar, redirects or retries.
// The caller owns original intent/checkpoint/resource authority; this helper
// neither establishes it nor implements resume/replacement behavior.
func putCPUInputBlobOnce(ctx context.Context, client *http.Client, target, approvedOrigin string, artifact contracts.Artifact, file *os.File) (result cpuInputPUTResult, resultErr error) {
	if file == nil {
		return result, errors.New("input upload requires an owned catalog file")
	}
	var ownedFailure *cpuInputWireError
	var ownedBody *cpuInputBody
	var transfer http.Client
	defer func() {
		if err := file.Close(); err != nil {
			result.FileCloseError = true
			resultErr = errors.Join(resultErr, &CPUInputLocalError{cause: err})
		}
		// The body guard's deferred Close has already joined all source reads.
		// Promote only the exact isolated Do branch, AFTER file closure. Any
		// independent helper/cleanup sibling changes resultErr and blocks this.
		if ownedFailure != nil && resultErr == ownedFailure && !result.SourceError && !result.FileCloseError && !result.ResponseCloseError && cpuOwnedPUTFailure(ctx, ownedFailure.cause, &transfer, ownedBody) {
			resultErr = &CPUInputPUTTransportError{cause: ownedFailure}
		}
	}()
	if err := artifact.Validate(); err != nil {
		return result, err
	}
	origin, err := url.Parse(approvedOrigin)
	if client == nil || err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil || origin.RawQuery != "" || origin.Fragment != "" || (origin.Path != "" && origin.Path != "/") || origin.Opaque != "" {
		return result, errors.New("explicit HTTPS upload origin and client required")
	}
	if !validCPUInputUploadHandle("syntax-only", target) {
		return result, errors.New("invalid upload target")
	}
	location, _ := url.Parse(target) // Syntax already checked without exposing its value.
	if location.Scheme+"://"+location.Host != origin.Scheme+"://"+origin.Host {
		return result, errors.New("upload target origin is not approved")
	}
	info, err := file.Stat()
	if err != nil {
		return result, &CPUInputLocalError{cause: err}
	}
	if !info.Mode().IsRegular() || info.Size() != artifact.Size {
		return result, errors.New("input upload file differs from approved artifact size")
	}
	body := &cpuInputBody{source: io.NewSectionReader(file, 0, artifact.Size), expected: artifact.Size}
	ownedBody = body
	// Stop late transport reads and join any current read BEFORE file closure.
	defer body.Close()
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, target, body)
	if err != nil {
		return result, &cpuInputWireError{cause: err}
	}
	request.ContentLength = artifact.Size
	if artifact.Size == 0 {
		request.Body = http.NoBody // Explicit zero length, not unknown/chunked.
	}
	request.Header.Set("Content-Type", artifact.MediaType)
	transfer = *client
	transfer.Jar = nil
	transfer.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	// This fresh helper request, not a caller's request, owns the exact guard.
	// No auth, GetBody, caller Cancel, jar or redirect hook runs after binding.
	bound := request.Body == body && request.GetBody == nil && request.Cancel == nil
	response, err := transfer.Do(request)
	// Do may return before its request-body goroutine finishes. Own that
	// boundary rather than releasing the source under a late body read.
	_ = body.Close()
	result.BytesRead = body.bytesRead()
	sourceErr := body.sourceError()
	result.SourceError = sourceErr != nil
	if err != nil {
		result.DoError = true
		// Do can wrap a local request-body error. Only a fully consumed,
		// source-clean EOF-only failure qualifies as an incomplete reply.
		if sourceErr == nil && result.BytesRead == artifact.Size && cpuInputOnlyEOF(err) {
			result.EOFQualified = true
			err = &CPUInputPUTEOFError{cause: err}
		}
		wireError := &cpuInputWireError{cause: err}
		if sourceErr == nil {
			if bound && response == nil && artifact.Size > 0 && result.BytesRead == artifact.Size && !result.EOFQualified && ctx.Err() == nil && httptrace.ContextClientTrace(ctx) == nil && cpuOwnedPUTFailure(ctx, err, &transfer, body) {
				ownedFailure = wireError
			}
			return result, wireError
		}
		return result, errors.Join(wireError, sourceErr)
	}
	resultErr = sourceErr
	result.Status, result.RetryAfter = response.StatusCode, cpuRetry(response.Header)
	if err := response.Body.Close(); err != nil {
		result.ResponseCloseError = true
		resultErr = errors.Join(resultErr, &CPUInputLocalError{cause: err})
	}
	if response.StatusCode != http.StatusOK && response.StatusCode != http.StatusCreated {
		return result, errors.Join(resultErr, &CPUHTTPError{Status: response.StatusCode, RetryAfter: result.RetryAfter})
	}
	if result.BytesRead != artifact.Size {
		return result, errors.Join(resultErr, errors.New("upload response arrived before the complete authorized body was read"))
	}
	return result, resultErr
}
