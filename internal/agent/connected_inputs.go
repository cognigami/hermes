package agent

import (
	"context"
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"io"
	"net"
	"net/http"
	"net/url"
)

func workInputs(w contracts.Work) []contracts.Artifact {
	refs := append([]contracts.Artifact{}, w.Package.Preparation...)
	for _, u := range w.Units {
		refs = append(refs, u.Inputs...)
	}
	return refs
}
func inputTransportFailure(err error) bool {
	if err == nil {
		return false
	}
	if _, joined := err.(interface{ Unwrap() []error }); joined {
		return false
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		if cause := wrapped.Unwrap(); cause != nil {
			return inputTransportFailure(cause)
		}
	}
	if err == context.Canceled || err == context.DeadlineExceeded || err == io.ErrUnexpectedEOF {
		return true
	}
	_, ok := err.(net.Error)
	return ok
}

type inputReader struct {
	io.Reader
	failure error
}

func (r *inputReader) Read(p []byte) (int, error) {
	n, e := r.Reader.Read(p)
	if e != nil && e != io.EOF {
		r.failure = e
	}
	return n, e
}
func inputReadCauseOnly(err, cause error) bool {
	if cause == nil || err == nil {
		return false
	}
	if err == cause {
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		return inputReadCauseOnly(wrapped.Unwrap(), cause)
	}
	return false
}

type retryInputAcquisition struct{ cause error }

func (e *retryInputAcquisition) Error() string { return e.cause.Error() }
func (e *retryInputAcquisition) Unwrap() error { return e.cause }

// This single GET attempt owns its response closure. Independent close/store
// failures remain outside the transport-only retry type.
func (r *runner) fetchInputOnce(ctx context.Context, a contracts.Artifact) error {
	req, err := http.NewRequestWithContext(ctx, "GET", r.cfg.Client.URL+"/v1/artifacts/"+a.Digest+"?assignment="+url.QueryEscape(r.j.Work.Assignment.AssignmentID), nil)
	if err != nil {
		return err
	}
	response, err := r.cfg.Client.HTTP.Do(req)
	if err != nil {
		if inputTransportFailure(err) {
			return &retryInputAcquisition{cause: err}
		}
		return err
	}
	if response.StatusCode != http.StatusOK {
		failure := &controllerclient.HTTPError{Status: response.StatusCode, Body: "input acquisition denied"}
		if closeErr := response.Body.Close(); closeErr != nil {
			return errors.Join(failure, closeErr)
		}
		if response.StatusCode >= 400 && response.StatusCode < 500 && response.StatusCode != http.StatusTooManyRequests {
			return applicationError(failure)
		}
		return &retryInputAcquisition{cause: failure}
	}
	reader := &inputReader{Reader: response.Body}
	err = r.publishBlob(ctx, a.Digest, a.Size, reader)
	if closeErr := response.Body.Close(); closeErr != nil {
		return errors.Join(err, closeErr)
	}
	if err == nil {
		return nil
	}
	if inputReadCauseOnly(err, reader.failure) && inputTransportFailure(reader.failure) {
		return &retryInputAcquisition{cause: err}
	}
	if err == context.Canceled || err == context.DeadlineExceeded {
		return applicationError(err)
	}
	return err
}
func (r *runner) fetchInputs(ctx context.Context) error {
	seen := map[string]bool{}
	for _, ref := range workInputs(r.j.Work) {
		if seen[ref.Digest] {
			continue
		}
		seen[ref.Digest] = true
		for {
			err := r.inputCacheOnce(ctx, ref, func() error { return r.fetchInputOnce(ctx, ref) })
			if err == nil {
				break
			}
			temporary, ok := err.(*retryInputAcquisition)
			if !ok {
				if err == context.Canceled || err == context.DeadlineExceeded {
					return applicationError(err)
				}
				return err
			}
			// Release the shared cache guard between read-only retry attempts.
			if waitErr := wait(ctx); waitErr != nil {
				return applicationError(errors.Join(temporary.cause, waitErr))
			}
		}
	}
	return nil
}
