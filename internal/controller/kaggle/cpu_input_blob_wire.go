package kaggle

// Blob DTO field names follow SDK 0.1.38, commit
// 46efde203816039e34205bb6cd62ad57d946c25a. This codec performs no RPC or upload.

import (
	"errors"
	"io"
	"path"

	"hermes/internal/contracts"
)

type cpuBlobUploadRequest struct {
	Type          string `json:"type"`
	Name          string `json:"name"`
	ContentType   string `json:"contentType"`
	ContentLength int64  `json:"contentLength"`
}

// The caller derives the single-component name from its validated manifest.
// Neither this request nor its declared length grants storage/upload authority.
func newCPUBlobUploadRequest(name string, artifact contracts.Artifact) (cpuBlobUploadRequest, error) {
	if !contracts.ValidPath(name) || path.Base(name) != name {
		return cpuBlobUploadRequest{}, errors.New("blob upload requires a single file name")
	}
	if err := artifact.Validate(); err != nil {
		return cpuBlobUploadRequest{}, err
	}
	return cpuBlobUploadRequest{Type: "DATASET", Name: name, ContentType: artifact.MediaType, ContentLength: artifact.Size}, nil
}

type cpuBlobUploadResponse struct {
	Token     string `json:"token"`
	CreateURL string `json:"createUrl"`
}

// An upstream decode/IO error may contain a capability in a field name or URL.
// Keep the structured cause for classification, but never expose it in Error.
// Callers must not print response values or unwrap this error for logging.
type cpuInputWireError struct{ cause error }

func (e *cpuInputWireError) Error() string { return "invalid CPU input upload response" }
func (e *cpuInputWireError) Unwrap() error { return e.cause }

func decodeCPUBlobUploadResponse(reader io.Reader) (cpuBlobUploadResponse, error) {
	var response cpuBlobUploadResponse
	if err := contracts.Decode(reader, &response); err != nil {
		return cpuBlobUploadResponse{}, &cpuInputWireError{cause: CPUOutputMetadataError(err)}
	}
	// This is only URL syntax validation. The future transport must separately
	// approve the exact origin before using it, without API auth or cookies.
	if !validCPUInputUploadHandle(response.Token, response.CreateURL) {
		return cpuBlobUploadResponse{}, &cpuInputWireError{cause: errors.New("missing upload capability or invalid HTTPS target")}
	}
	return response, nil
}
