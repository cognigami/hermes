package kaggle

// Wire names follow the PINNED official SDK 6b2aeef1709a65d633f2bccc8e5584c9bee49669:
// kagglesdk/kernels/{services,types}/kernels_api_service.py. These are JSON POST
// service methods, not the legacy endpoint strings on generated request types.
import (
	"bytes"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"io"
	"unicode/utf8"
)

// decodeCPUKernel permits the bounded immutable source inside GetKernel while
// retaining the ordinary strict metadata cap for everything except that one
// string. Redaction preserves original field names, duplicates, unknown fields
// and trailing bytes for contracts.Decode; it is not a permissive re-marshal.
func decodeCPUKernel(r io.Reader, dst *cpuKernelResponse, sourceLimit int) error {
	if sourceLimit < 1 || sourceLimit > MaxPreparedSourceBytes {
		return errors.New("invalid source response bound")
	}
	bound := 6*sourceLimit + contracts.MaxMetadataBytes
	body, e := io.ReadAll(io.LimitReader(r, int64(bound)+1))
	if e != nil {
		return e
	}
	if len(body) > bound || !utf8.Valid(body) {
		return errors.New("kernel response envelope too large or invalid UTF-8")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	token, e := decoder.Token()
	if e != nil {
		return e
	}
	if token != json.Delim('{') {
		return errors.New("kernel response must be object")
	}
	start, end := -1, -1
	source := ""
	roots := map[string]bool{}
	for decoder.More() {
		keyToken, e := decoder.Token()
		if e != nil {
			return e
		}
		key, ok := keyToken.(string)
		if !ok || roots[key] {
			return errors.New("invalid/duplicate kernel response field")
		}
		roots[key] = true
		if key != "blob" {
			var raw json.RawMessage
			if e = decoder.Decode(&raw); e != nil {
				return e
			}
			continue
		}
		token, e = decoder.Token()
		if e != nil {
			return e
		}
		if token == nil {
			continue
		}
		if token != json.Delim('{') {
			return errors.New("kernel blob must be object")
		}
		fields := map[string]bool{}
		for decoder.More() {
			keyToken, e = decoder.Token()
			if e != nil {
				return e
			}
			key, ok = keyToken.(string)
			if !ok || fields[key] {
				return errors.New("invalid/duplicate kernel blob field")
			}
			fields[key] = true
			var raw json.RawMessage
			if e = decoder.Decode(&raw); e != nil {
				return e
			}
			if key == "source" {
				if len(raw) == 0 || raw[0] != '"' {
					return errors.New("kernel source must be string")
				}
				if e = json.Unmarshal(raw, &source); e != nil {
					return e
				}
				if len(source) > sourceLimit {
					return errors.New("kernel source exceeds raw bound")
				}
				end = int(decoder.InputOffset())
				start = end - len(raw)
			}
		}
		if _, e = decoder.Token(); e != nil {
			return e
		}
	}
	if _, e = decoder.Token(); e != nil {
		return e
	}
	metadata := body
	if start >= 0 {
		metadata = make([]byte, 0, len(body)-(end-start)+2)
		metadata = append(metadata, body[:start]...)
		metadata = append(metadata, '"', '"')
		metadata = append(metadata, body[end:]...)
	}
	if e = contracts.Decode(bytes.NewReader(metadata), dst); e != nil {
		return e
	}
	if dst.Blob != nil {
		dst.Blob.Source = source
	}
	return nil
}

type cpuVersionRequest struct {
	UserName     string `json:"userName"`
	KernelSlug   string `json:"kernelSlug"`
	VersionLabel string `json:"versionLabel"`
}
type cpuFilesRequest struct {
	UserName     string `json:"userName"`
	KernelSlug   string `json:"kernelSlug"`
	VersionLabel string `json:"versionLabel"`
	PageSize     int    `json:"pageSize"`
	PageToken    string `json:"pageToken,omitempty"`
}
type cpuSaveRequest struct {
	Slug                   string   `json:"slug"`
	NewTitle               string   `json:"newTitle"`
	Text                   string   `json:"text"`
	Language               string   `json:"language"`
	KernelType             string   `json:"kernelType"`
	DatasetDataSources     []string `json:"datasetDataSources"`
	KernelDataSources      []string `json:"kernelDataSources"`
	CompetitionDataSources []string `json:"competitionDataSources"`
	ModelDataSources       []string `json:"modelDataSources"`
	IsPrivate              bool     `json:"isPrivate"`
	EnableGPU              bool     `json:"enableGpu"`
	EnableTPU              bool     `json:"enableTpu"`
	EnableInternet         bool     `json:"enableInternet"`
	SessionTimeoutSeconds  int64    `json:"sessionTimeoutSeconds,omitempty"`
	MachineShape           string   `json:"machineShape"`
}
type cpuSaveResponse struct {
	Ref                       string   `json:"ref"`
	URL                       string   `json:"url"`
	VersionNumber             *int64   `json:"versionNumber"`
	KernelID                  int64    `json:"kernelId"`
	Error                     string   `json:"error"`
	InvalidTags               []string `json:"invalidTags"`
	InvalidDatasetSources     []string `json:"invalidDatasetSources"`
	InvalidCompetitionSources []string `json:"invalidCompetitionSources"`
	InvalidKernelSources      []string `json:"invalidKernelSources"`
	InvalidModelSources       []string `json:"invalidModelSources"`
}
type cpuMetadata struct {
	ID                     int64           `json:"id"`
	Ref                    string          `json:"ref"`
	Title                  string          `json:"title"`
	Author                 string          `json:"author"`
	Slug                   string          `json:"slug"`
	LastRunTime            json.RawMessage `json:"lastRunTime"`
	Language               string          `json:"language"`
	KernelType             string          `json:"kernelType"`
	IsPrivate              *bool           `json:"isPrivate"`
	EnableGPU              *bool           `json:"enableGpu"`
	EnableTPU              *bool           `json:"enableTpu"`
	EnableInternet         *bool           `json:"enableInternet"`
	CategoryIDs            []string        `json:"categoryIds"`
	DatasetDataSources     []string        `json:"datasetDataSources"`
	KernelDataSources      []string        `json:"kernelDataSources"`
	CompetitionDataSources []string        `json:"competitionDataSources"`
	ModelDataSources       []string        `json:"modelDataSources"`
	TotalVotes             int64           `json:"totalVotes"`
	CurrentVersionNumber   *int64          `json:"currentVersionNumber"`
	DockerImage            string          `json:"dockerImage"`
	MachineShape           string          `json:"machineShape"`
}
type cpuKernelResponse struct {
	Metadata *cpuMetadata   `json:"metadata"`
	Blob     *cpuKernelBlob `json:"blob"`
}
type cpuKernelBlob struct {
	Source     string `json:"source"`
	Language   string `json:"language"`
	KernelType string `json:"kernelType"`
	Slug       string `json:"slug"`
}
type cpuStatusResponse struct {
	Status         json.RawMessage `json:"status"`
	FailureMessage string          `json:"failureMessage"`
}
type cpuListFilesResponse struct {
	Files         []cpuFile `json:"files"`
	NextPageToken string    `json:"nextPageToken"`
}
type cpuFile struct {
	Name         string `json:"name"`
	Size         *int64 `json:"size"`
	CreationDate string `json:"creationDate"`
}
type cpuOutputResponse struct {
	Files         []cpuOutputFile `json:"files"`
	Log           string          `json:"log"`
	NextPageToken string          `json:"nextPageToken"`
}
type cpuOutputFile struct {
	URL      string `json:"url"`
	FileName string `json:"fileName"`
}
