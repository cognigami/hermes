package kaggle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"hermes/internal/contracts"
)

// These operations make one HTTP attempt, not a resumable staging protocol.
// The future controller orchestrator must persist intent before effects and
// must not repeat an ambiguous operation on recovery merely because its request
// can be reconstructed. No returned handle/ack establishes v1, privacy or READY.
func (p *CPUHTTP) startCPUInputBlobOnce(ctx context.Context, name string, artifact contracts.Artifact) (result cpuBlobUploadResponse, resultErr error) {
	request, err := newCPUBlobUploadRequest(name, artifact)
	if err != nil {
		return cpuBlobUploadResponse{}, &cpuInputHTTPError{cause: err}
	}
	response, err := p.apiService(ctx, "blobs.BlobApiService", "StartBlobUpload", request)
	if err != nil {
		return cpuBlobUploadResponse{}, &cpuInputHTTPError{cause: err}
	}
	defer closeCPUInputResponse(response.Body, &resultErr)
	result, decodeErr := decodeCPUBlobUploadResponse(cpuResponseReader{Reader: response.Body})
	if response.StatusCode != http.StatusOK {
		return cpuBlobUploadResponse{}, &CPUHTTPError{Status: response.StatusCode, RetryAfter: cpuRetry(response.Header), bodyError: decodeErr}
	}
	if decodeErr != nil {
		return cpuBlobUploadResponse{}, decodeErr
	}
	// URL syntax was checked by the codec. Origin approval and any unsigned PUT
	// belong to a later transport; this operation never follows the capability.
	return result, nil
}

// SDK 0.1.38 wire evidence only. Missing fields differ from explicitly present
// empty strings. Explicit nulls are rejected by the private decoder below.
type cpuDatasetCreateResponse struct {
	Ref         *string  `json:"ref"`
	URL         *string  `json:"url"`
	Status      *string  `json:"status"`
	Error       *string  `json:"error"`
	InvalidTags []string `json:"invalidTags"`
}

var errCPUInputDatasetRejected = errors.New("CPU input dataset creation rejected")

// Underlying transport/decode errors can contain capability-bearing URLs or
// field names. Preserve structured causes, but never interpolate them in Error.
// Callers must not log response fields or unwrap causes for logging.
type cpuInputHTTPError struct{ cause error }

func (e *cpuInputHTTPError) Error() string { return "CPU input API operation failed" }
func (e *cpuInputHTTPError) Unwrap() error { return e.cause }

// Closing a response is a separate owned IO result, not remote body-decode
// provenance. Keep that sibling even if another branch is cancellation/HTTP.
func closeCPUInputResponse(body io.Closer, resultErr *error) {
	if err := body.Close(); err != nil {
		wrapped := &cpuInputHTTPError{cause: &CPUInputLocalError{cause: err}}
		if *resultErr == nil {
			*resultErr = wrapped
		} else {
			*resultErr = errors.Join(*resultErr, wrapped)
		}
	}
}

func decodeCPUInputDatasetCreateResponse(reader io.Reader) (cpuDatasetCreateResponse, error) {
	var response cpuDatasetCreateResponse
	var body json.RawMessage
	// Only the first decode consumes a remote response. Later decoding and
	// field checks operate on local bytes and retain semantic-error origins.
	if err := contracts.Decode(reader, &body); err != nil {
		return response, &cpuInputHTTPError{cause: CPUOutputMetadataError(err)}
	}
	if err := contracts.Decode(bytes.NewReader(body), &response); err != nil {
		return cpuDatasetCreateResponse{}, &cpuInputHTTPError{cause: err}
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return cpuDatasetCreateResponse{}, &cpuInputHTTPError{cause: err}
	}
	if fields == nil {
		return cpuDatasetCreateResponse{}, &cpuInputHTTPError{cause: errors.New("dataset creation response must be an object")}
	}
	for _, value := range fields {
		if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return cpuDatasetCreateResponse{}, &cpuInputHTTPError{cause: errors.New("dataset creation response contains null")}
		}
	}
	// encoding/json otherwise accepts null string-array entries as empty
	// strings. Check the original tokens without re-encoding the object.
	for key, value := range fields {
		if !bytes.EqualFold([]byte(key), []byte("invalidTags")) {
			continue
		}
		var tags []json.RawMessage
		if err := json.Unmarshal(value, &tags); err != nil {
			return cpuDatasetCreateResponse{}, &cpuInputHTTPError{cause: err}
		}
		for _, tag := range tags {
			if bytes.Equal(bytes.TrimSpace(tag), []byte("null")) {
				return cpuDatasetCreateResponse{}, &cpuInputHTTPError{cause: errors.New("dataset creation response contains null tag")}
			}
		}
	}
	return response, nil
}

func (p *CPUHTTP) createCPUInputDatasetOnce(ctx context.Context, manifest CPUInputManifest, checkpoint CPUInputCheckpoint) (result cpuDatasetCreateResponse, resultErr error) {
	request, err := newCPUDatasetCreateRequest(manifest, checkpoint)
	if err != nil {
		return cpuDatasetCreateResponse{}, &cpuInputHTTPError{cause: err}
	}
	response, err := p.apiService(ctx, "datasets.DatasetApiService", "CreateDataset", request)
	if err != nil {
		return cpuDatasetCreateResponse{}, &cpuInputHTTPError{cause: err}
	}
	defer closeCPUInputResponse(response.Body, &resultErr)
	result, decodeErr := decodeCPUInputDatasetCreateResponse(cpuResponseReader{Reader: response.Body})
	if response.StatusCode != http.StatusOK {
		return cpuDatasetCreateResponse{}, &CPUHTTPError{Status: response.StatusCode, RetryAfter: cpuRetry(response.Header), bodyError: decodeErr}
	}
	if decodeErr != nil {
		return cpuDatasetCreateResponse{}, decodeErr
	}
	if result.Error != nil && *result.Error != "" || len(result.InvalidTags) != 0 {
		return result, errCPUInputDatasetRejected
	}
	// No accepted-status vocabulary, exact version or observed privacy is
	// inferred, even from a populated response or a valid empty object.
	return result, nil
}
