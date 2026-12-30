package kaggle

// Read-only SDK 0.1.38 wire evidence at commit
// 46efde203816039e34205bb6cd62ad57d946c25a. GetDataset returns ApiDataset directly,
// not a metadata envelope. These operations never qualify or promote an input.
import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"unicode/utf8"

	"hermes/internal/contracts"
)

type cpuInputDatasetRequest struct {
	OwnerSlug   string `json:"ownerSlug"`
	DatasetSlug string `json:"datasetSlug"`
}
type cpuInputDatasetFilesRequest struct {
	OwnerSlug            string `json:"ownerSlug"`
	DatasetSlug          string `json:"datasetSlug"`
	DatasetVersionNumber int64  `json:"datasetVersionNumber"`
	PageToken            string `json:"pageToken,omitempty"`
	PageSize             int    `json:"pageSize"`
}

type cpuInputDatasetFile struct {
	Ref          *string         `json:"ref"`
	DatasetRef   *string         `json:"datasetRef"`
	OwnerRef     *string         `json:"ownerRef"`
	Name         *string         `json:"name"`
	TotalBytes   *int64          `json:"totalBytes"`
	CreationDate json.RawMessage `json:"creationDate"`
	Description  json.RawMessage `json:"description"`
	FileType     json.RawMessage `json:"fileType"`
	URL          json.RawMessage `json:"url"`
	Columns      json.RawMessage `json:"columns"`
}
type cpuInputDatasetVersion struct {
	VersionNumber *int64          `json:"versionNumber"`
	Status        *string         `json:"status"`
	CreationDate  json.RawMessage `json:"creationDate"`
	CreatorName   json.RawMessage `json:"creatorName"`
	CreatorRef    json.RawMessage `json:"creatorRef"`
	VersionNotes  json.RawMessage `json:"versionNotes"`
}

// Pointers preserve absent privacy/version/size rather than inventing false or
// zero observations. Raw fields are explicitly named SDK metadata only; their
// contents remain opaque under the same strict overall metadata bound.
type cpuInputDatasetMetadata struct {
	ID                   *int64                   `json:"id"`
	Ref                  *string                  `json:"ref"`
	IsPrivate            *bool                    `json:"isPrivate"`
	CurrentVersionNumber *int64                   `json:"currentVersionNumber"`
	OwnerRef             *string                  `json:"ownerRef"`
	Files                []cpuInputDatasetFile    `json:"files"`
	Versions             []cpuInputDatasetVersion `json:"versions"`
	Subtitle             json.RawMessage          `json:"subtitle"`
	CreatorName          json.RawMessage          `json:"creatorName"`
	CreatorURL           json.RawMessage          `json:"creatorUrl"`
	TotalBytes           json.RawMessage          `json:"totalBytes"`
	URL                  json.RawMessage          `json:"url"`
	LastUpdated          json.RawMessage          `json:"lastUpdated"`
	DownloadCount        json.RawMessage          `json:"downloadCount"`
	IsFeatured           json.RawMessage          `json:"isFeatured"`
	LicenseName          json.RawMessage          `json:"licenseName"`
	Description          json.RawMessage          `json:"description"`
	OwnerName            json.RawMessage          `json:"ownerName"`
	KernelCount          json.RawMessage          `json:"kernelCount"`
	Title                json.RawMessage          `json:"title"`
	TopicCount           json.RawMessage          `json:"topicCount"`
	ViewCount            json.RawMessage          `json:"viewCount"`
	VoteCount            json.RawMessage          `json:"voteCount"`
	UsabilityRating      json.RawMessage          `json:"usabilityRating"`
	Tags                 json.RawMessage          `json:"tags"`
	ThumbnailImageURL    json.RawMessage          `json:"thumbnailImageUrl"`
}
type cpuInputDatasetStatus struct {
	RawStatus json.RawMessage `json:"status"`
}
type cpuInputDatasetFiles struct {
	DatasetFiles  []cpuInputDatasetFile `json:"datasetFiles"`
	ErrorMessage  *string               `json:"errorMessage"`
	NextPageToken *string               `json:"nextPageToken"`
}

func validCPUInputDatasetRequest(owner, slug string) bool {
	// Positive version/private here are only reuse of local identity-shape
	// validation, not an observation or assertion about a provider dataset.
	return (Ref{Owner: owner, Slug: slug, Version: 1, Private: true}).Validate() == nil &&
		inputCheckpointText(owner) && inputCheckpointText(slug) && !strings.ContainsAny(owner+slug, "/\\?#")
}

// Decode only a strict bounded object. Close failures are independent IO causes,
// not remote response provenance; retain both through the shared safe wrapper.
func finishCPUInputInspection(response *http.Response, target any) (resultErr error) {
	defer closeCPUInputResponse(response.Body, &resultErr)
	var body json.RawMessage
	decodeErr := CPUOutputMetadataError(contracts.Decode(cpuResponseReader{Reader: response.Body}, &body))
	if decodeErr == nil {
		trimmed := bytes.TrimSpace(body)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			decodeErr = errors.New("input inspection response must be an object")
		} else {
			decodeErr = contracts.Decode(bytes.NewReader(body), target)
		}
	}
	if response.StatusCode != http.StatusOK {
		return &CPUHTTPError{Status: response.StatusCode, RetryAfter: cpuRetry(response.Header), bodyError: decodeErr}
	}
	if decodeErr != nil {
		return &cpuInputHTTPError{cause: decodeErr}
	}
	return nil
}

func (p *CPUHTTP) getCPUInputDataset(ctx context.Context, owner, slug string) (cpuInputDatasetMetadata, error) {
	var result cpuInputDatasetMetadata
	if !validCPUInputDatasetRequest(owner, slug) {
		return result, &cpuInputHTTPError{cause: errors.New("invalid dataset inspection identity")}
	}
	response, err := p.apiService(ctx, "datasets.DatasetApiService", "GetDataset", cpuInputDatasetRequest{owner, slug})
	if err != nil {
		return result, &cpuInputHTTPError{cause: err}
	}
	if err = finishCPUInputInspection(response, &result); err != nil {
		return cpuInputDatasetMetadata{}, err
	}
	return result, nil
}
func (p *CPUHTTP) getCPUInputDatasetStatus(ctx context.Context, owner, slug string) (cpuInputDatasetStatus, error) {
	var result cpuInputDatasetStatus
	if !validCPUInputDatasetRequest(owner, slug) {
		return result, &cpuInputHTTPError{cause: errors.New("invalid dataset inspection identity")}
	}
	response, err := p.apiService(ctx, "datasets.DatasetApiService", "GetDatasetStatus", cpuInputDatasetRequest{owner, slug})
	if err != nil {
		return result, &cpuInputHTTPError{cause: err}
	}
	if err = finishCPUInputInspection(response, &result); err != nil {
		return cpuInputDatasetStatus{}, err
	}
	return result, nil
}
func (p *CPUHTTP) listCPUInputDatasetFiles(ctx context.Context, owner, slug string, version int64, token string, size int) (cpuInputDatasetFiles, error) {
	var result cpuInputDatasetFiles
	if !validCPUInputDatasetRequest(owner, slug) || version < 1 || size < 1 || size > MaxOutputEntries || len(token) > 4096 || !utf8.ValidString(token) {
		return result, &cpuInputHTTPError{cause: errors.New("invalid exact-version dataset file request")}
	}
	request := cpuInputDatasetFilesRequest{OwnerSlug: owner, DatasetSlug: slug, DatasetVersionNumber: version, PageToken: token, PageSize: size}
	response, err := p.apiService(ctx, "datasets.DatasetApiService", "ListDatasetFiles", request)
	if err != nil {
		return result, &cpuInputHTTPError{cause: err}
	}
	if err = finishCPUInputInspection(response, &result); err != nil {
		return cpuInputDatasetFiles{}, err
	}
	if len(result.DatasetFiles) > size || result.NextPageToken != nil && len(*result.NextPageToken) > 4096 {
		return cpuInputDatasetFiles{}, &cpuInputHTTPError{cause: errors.New("dataset file page exceeds requested bound")}
	}
	return result, nil
}
