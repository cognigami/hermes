package kaggle

// Wire names follow the PINNED official SDK 6b2aeef1709a65d633f2bccc8e5584c9bee49669:
// kagglesdk/kernels/{services,types}/kernels_api_service.py. These are JSON POST
// service methods, not the legacy endpoint strings on generated request types.
import "encoding/json"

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
	SessionTimeoutSeconds  int64    `json:"sessionTimeoutSeconds"`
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
