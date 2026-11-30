package kaggle

import (
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"unicode/utf8"

	"hermes/internal/contracts"
)

type CPUInputDatasetSpec struct {
	Owner       string `json:"owner"`
	Slug        string `json:"slug"`
	Title       string `json:"title"`
	LicenseName string `json:"license_name"`
}

type CPUInputUploadState struct {
	Started   bool   `json:"started"`
	Token     string `json:"token"`
	CreateURL string `json:"create_url"`
	Complete  bool   `json:"complete"`
}

// CPUInputCheckpoint contains upload capabilities. Persist it only in protected
// controller state, never in public owner metadata, the catalog or notebook code.
// A started intent without its returned handle is unknown, not permission to
// start another upload. A create acknowledgment establishes neither v1 nor READY.
type CPUInputCheckpoint struct {
	SchemaVersion        int                   `json:"schema_version"`
	Manifest             contracts.Artifact    `json:"manifest"`
	Dataset              CPUInputDatasetSpec   `json:"dataset"`
	Uploads              []CPUInputUploadState `json:"uploads"`
	DatasetCreateStarted bool                  `json:"dataset_create_started"`
	CreateAcknowledged   bool                  `json:"create_acknowledged"`
}

func inputCheckpointText(value string) bool {
	if value == "" || !utf8.ValidString(value) {
		return false
	}
	for _, c := range value {
		if c < 32 || c == 127 {
			return false
		}
	}
	return true
}

// Syntax validation is shared with wire decoding; transport must still
// independently approve the exact upload origin before using any capability.
func validCPUInputUploadHandle(token, target string) bool {
	location, err := url.Parse(target)
	return inputCheckpointText(token) && inputCheckpointText(target) && err == nil && location.Scheme == "https" && location.Hostname() != "" && location.User == nil && location.Fragment == "" && location.Opaque == ""
}

func (s CPUInputCheckpoint) Clone() CPUInputCheckpoint {
	s.Uploads = append([]CPUInputUploadState(nil), s.Uploads...)
	return s
}

// Validate assumes manifest has separately passed its original plan/agent
// binding validation. Errors intentionally contain no capability values.
func (s CPUInputCheckpoint) Validate(manifest CPUInputManifest) error {
	body, err := json.Marshal(manifest)
	if err != nil {
		return errors.New("invalid input manifest metadata")
	}
	expected := contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/json"}
	if s.SchemaVersion != 1 || manifest.SchemaVersion != 1 || len(manifest.Files) == 0 || s.Manifest != expected || len(s.Uploads) != len(manifest.Files) {
		return errors.New("input checkpoint manifest binding mismatch")
	}
	for _, value := range []string{s.Dataset.Owner, s.Dataset.Slug, s.Dataset.Title, s.Dataset.LicenseName} {
		if !inputCheckpointText(value) || len(value) > 256 || strings.TrimSpace(value) != value {
			return errors.New("invalid dataset intent metadata")
		}
	}
	if strings.ContainsAny(s.Dataset.Owner+s.Dataset.Slug, "/\\?#") {
		return errors.New("invalid dataset intent identity")
	}
	allComplete := true
	for _, upload := range s.Uploads {
		handle := upload.Token != "" || upload.CreateURL != ""
		if handle && (!upload.Started || !validCPUInputUploadHandle(upload.Token, upload.CreateURL)) {
			return errors.New("invalid private upload handle")
		}
		if upload.Complete && (!upload.Started || !handle) {
			return errors.New("upload completion lacks its original intent and handle")
		}
		allComplete = allComplete && upload.Complete
	}
	if s.DatasetCreateStarted && !allComplete || s.CreateAcknowledged && !s.DatasetCreateStarted {
		return errors.New("dataset create precedes completed uploads or intent")
	}
	encoded, err := json.Marshal(s)
	if err != nil || len(encoded) > contracts.MaxMetadataBytes {
		return errors.New("private input checkpoint exceeds metadata bound")
	}
	return nil
}

// ValidateNext permits only monotonic progress. Handle creation and completion
// require their preceding intent/handle to have already been checkpointed.
func (s CPUInputCheckpoint) ValidateNext(previous CPUInputCheckpoint, manifest CPUInputManifest) error {
	if err := previous.Validate(manifest); err != nil {
		return err
	}
	if err := s.Validate(manifest); err != nil {
		return err
	}
	if s.Manifest != previous.Manifest || s.Dataset != previous.Dataset || previous.DatasetCreateStarted && !s.DatasetCreateStarted || previous.CreateAcknowledged && !s.CreateAcknowledged {
		return errors.New("input checkpoint identity or create progress changed")
	}
	for i, next := range s.Uploads {
		old := previous.Uploads[i]
		if old.Started && !next.Started || old.Complete && !next.Complete || old.Token != "" && (next.Token != old.Token || next.CreateURL != old.CreateURL) {
			return errors.New("input upload intent, handle or completion regressed")
		}
		if !old.Started && next.Token != "" || !old.Complete && next.Complete && old.Token == "" {
			return errors.New("upload effect precedes its durable intent or handle")
		}
	}
	if !previous.DatasetCreateStarted && s.CreateAcknowledged {
		return errors.New("dataset acknowledgment precedes durable create intent")
	}
	return nil
}
