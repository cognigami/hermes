package kaggle

// Private CreateDataset DTOs follow SDK 0.1.38 at commit
// 46efde203816039e34205bb6cd62ad57d946c25a. Building JSON performs no RPC and
// does not establish server idempotency, directory layout, privacy or readiness.

import (
	"errors"
	"path"
)

type cpuDatasetFileToken struct {
	Token string `json:"token"`
}

type cpuDatasetUploadDirectory struct {
	Name  string                `json:"name"`
	Files []cpuDatasetFileToken `json:"files"`
}

type cpuDatasetCreateRequest struct {
	OwnerSlug   string                      `json:"ownerSlug"`
	Slug        string                      `json:"slug"`
	Title       string                      `json:"title"`
	LicenseName string                      `json:"licenseName"`
	IsPrivate   bool                        `json:"isPrivate"`
	Files       []cpuDatasetFileToken       `json:"files"`
	Directories []cpuDatasetUploadDirectory `json:"directories"`
}

// This request is only a representation of an already recorded intent. The
// caller must not dispatch it again on recovery merely because it can rebuild
// the same JSON. All tokens remain protected input-staging data, never status.
// Direct directory preservation still requires separate target qualification.
func newCPUDatasetCreateRequest(manifest CPUInputManifest, checkpoint CPUInputCheckpoint) (cpuDatasetCreateRequest, error) {
	var request cpuDatasetCreateRequest
	if err := checkpoint.Validate(manifest); err != nil {
		return request, err
	}
	if !checkpoint.DatasetCreateStarted || checkpoint.CreateAcknowledged {
		return request, errors.New("dataset creation requires an unacknowledged recorded intent")
	}
	request = cpuDatasetCreateRequest{OwnerSlug: checkpoint.Dataset.Owner, Slug: checkpoint.Dataset.Slug, Title: checkpoint.Dataset.Title, LicenseName: checkpoint.Dataset.LicenseName, IsPrivate: true}
	blobs := cpuDatasetUploadDirectory{Name: "blobs"}
	for i, file := range manifest.Files {
		if !checkpoint.Uploads[i].Complete {
			return cpuDatasetCreateRequest{}, errors.New("dataset creation requires completed uploads")
		}
		token := cpuDatasetFileToken{Token: checkpoint.Uploads[i].Token}
		switch {
		case i == 0 && file.Path == "hermes-agent":
			request.Files = append(request.Files, token)
		case i > 0 && path.Dir(file.Path) == "blobs" && path.Base(file.Path) == file.Artifact.Digest:
			blobs.Files = append(blobs.Files, token)
		default:
			return cpuDatasetCreateRequest{}, errors.New("dataset file differs from fixed input layout")
		}
	}
	if len(blobs.Files) != 0 {
		request.Directories = append(request.Directories, blobs)
	}
	return request, nil
}
