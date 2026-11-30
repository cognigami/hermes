package kaggle

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

func inputCheckpointFixture(t *testing.T) (CPUInputCheckpoint, CPUInputManifest) {
	t.Helper()
	plan, spec := nbFixture(t)
	manifest, err := BuildCPUInputManifest(plan, spec.AgentArtifact)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	state := CPUInputCheckpoint{SchemaVersion: 1, Manifest: contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/json"}, Dataset: CPUInputDatasetSpec{Owner: "owner", Slug: "unique-input", Title: "Immutable input fixture", LicenseName: "other"}, Uploads: make([]CPUInputUploadState, len(manifest.Files))}
	if err = state.Validate(manifest); err != nil {
		t.Fatal(err)
	}
	return state, manifest
}
func checkpointCompleteUploads(t *testing.T, state CPUInputCheckpoint, manifest CPUInputManifest) CPUInputCheckpoint {
	t.Helper()
	for i := range state.Uploads {
		next := state.Clone()
		next.Uploads[i].Started = true
		if err := next.ValidateNext(state, manifest); err != nil {
			t.Fatal(err)
		}
		state = next.Clone()
		next.Uploads[i].Token = fmt.Sprintf("SYNTHETIC-CAPABILITY-TOKEN-%d", i)
		next.Uploads[i].CreateURL = fmt.Sprintf("https://synthetic.invalid/upload?cap=SYNTHETIC-CAPABILITY-URL-%d", i)
		if err := next.ValidateNext(state, manifest); err != nil {
			t.Fatal(err)
		}
		state = next.Clone()
		next.Uploads[i].Complete = true
		if err := next.ValidateNext(state, manifest); err != nil {
			t.Fatal(err)
		}
		state = next.Clone()
	}
	return state
}
func TestCPUInputCheckpointMonotonicIntentHandleAndCreate(t *testing.T) {
	initial, manifest := inputCheckpointFixture(t)
	state := initial.Clone()
	state.Uploads[0].Started = true
	if err := state.ValidateNext(initial, manifest); err != nil {
		t.Fatal(err)
	}
	if state.Uploads[0].Token != "" || state.Uploads[0].Complete || state.CreateAcknowledged {
		t.Fatal("intent invented a response or completion")
	}
	copy := state.Clone()
	copy.Uploads[0].Started = false
	if !state.Uploads[0].Started {
		t.Fatal("checkpoint clone aliases uploads")
	}
	state = checkpointCompleteUploads(t, initial, manifest)
	next := state.Clone()
	next.DatasetCreateStarted = true
	if err := next.ValidateNext(state, manifest); err != nil {
		t.Fatal(err)
	}
	state = next.Clone()
	next.CreateAcknowledged = true
	if err := next.ValidateNext(state, manifest); err != nil {
		t.Fatal(err)
	}
	if err := next.ValidateNext(next.Clone(), manifest); err != nil {
		t.Fatal("idempotent checkpoint rejected", err)
	}
}
func TestCPUInputCheckpointRejectsInvalidMetadataWithoutLeakingCapabilities(t *testing.T) {
	initial, manifest := inputCheckpointFixture(t)
	for _, test := range []struct {
		name   string
		change func(*CPUInputCheckpoint)
	}{
		{"schema", func(s *CPUInputCheckpoint) { s.SchemaVersion = 2 }},
		{"manifest", func(s *CPUInputCheckpoint) { s.Manifest.Digest = contracts.Hash([]byte("foreign")) }},
		{"upload-count", func(s *CPUInputCheckpoint) { s.Uploads = s.Uploads[:1] }},
		{"dataset", func(s *CPUInputCheckpoint) { s.Dataset.Owner = "foreign/owner" }},
		{"dataset-control", func(s *CPUInputCheckpoint) { s.Dataset.Title = "bad\nSYNTHETIC-CAPABILITY" }},
		{"complete-without-start", func(s *CPUInputCheckpoint) { s.Uploads[0].Complete = true }},
		{"token-only", func(s *CPUInputCheckpoint) {
			s.Uploads[0] = CPUInputUploadState{Started: true, Token: "SYNTHETIC-CAPABILITY"}
		}},
		{"url-only", func(s *CPUInputCheckpoint) {
			s.Uploads[0] = CPUInputUploadState{Started: true, CreateURL: "https://synthetic.invalid/SYNTHETIC-CAPABILITY"}
		}},
		{"http", func(s *CPUInputCheckpoint) {
			s.Uploads[0] = CPUInputUploadState{Started: true, Token: "SYNTHETIC-CAPABILITY", CreateURL: "http://synthetic.invalid/SYNTHETIC-CAPABILITY"}
		}},
		{"empty-hostname", func(s *CPUInputCheckpoint) {
			s.Uploads[0] = CPUInputUploadState{Started: true, Token: "SYNTHETIC-CAPABILITY", CreateURL: "https://:443/SYNTHETIC-CAPABILITY"}
		}},
		{"userinfo", func(s *CPUInputCheckpoint) {
			s.Uploads[0] = CPUInputUploadState{Started: true, Token: "SYNTHETIC-CAPABILITY", CreateURL: "https://SYNTHETIC-CAPABILITY@synthetic.invalid/upload"}
		}},
		{"url-control", func(s *CPUInputCheckpoint) {
			s.Uploads[0] = CPUInputUploadState{Started: true, Token: "SYNTHETIC-CAPABILITY", CreateURL: "https://synthetic.invalid/\nSYNTHETIC-CAPABILITY"}
		}},
		{"metadata-bound", func(s *CPUInputCheckpoint) {
			s.Uploads[0] = CPUInputUploadState{Started: true, Token: strings.Repeat("x", contracts.MaxMetadataBytes), CreateURL: "https://synthetic.invalid/SYNTHETIC-CAPABILITY"}
		}},
		{"create-before-upload", func(s *CPUInputCheckpoint) { s.DatasetCreateStarted = true }},
		{"ack-without-create", func(s *CPUInputCheckpoint) { s.CreateAcknowledged = true }},
	} {
		t.Run(test.name, func(t *testing.T) {
			next := initial.Clone()
			test.change(&next)
			err := next.Validate(manifest)
			if err == nil {
				t.Fatal("invalid checkpoint accepted")
			}
			if strings.Contains(err.Error(), "SYNTHETIC-CAPABILITY") || strings.Contains(err.Error(), "synthetic.invalid") {
				t.Fatal("private capability leaked in error")
			}
		})
	}
}
func TestCPUInputCheckpointRejectsSkippedEffectsAndRegressions(t *testing.T) {
	initial, manifest := inputCheckpointFixture(t)
	completed := checkpointCompleteUploads(t, initial, manifest)
	completed.DatasetCreateStarted, completed.CreateAcknowledged = true, true
	for _, test := range []struct {
		name   string
		change func(*CPUInputCheckpoint)
	}{
		{"clear-intent", func(s *CPUInputCheckpoint) { s.Uploads[0] = CPUInputUploadState{} }},
		{"clear-completion", func(s *CPUInputCheckpoint) { s.Uploads[0].Complete = false }},
		{"replace-token", func(s *CPUInputCheckpoint) { s.Uploads[0].Token = "other-token" }},
		{"replace-url", func(s *CPUInputCheckpoint) { s.Uploads[0].CreateURL = "https://synthetic.invalid/other" }},
		{"reorder", func(s *CPUInputCheckpoint) { s.Uploads[0], s.Uploads[1] = s.Uploads[1], s.Uploads[0] }},
		{"dataset-owner", func(s *CPUInputCheckpoint) { s.Dataset.Owner = "other" }},
		{"dataset-slug", func(s *CPUInputCheckpoint) { s.Dataset.Slug = "other-input" }},
		{"dataset-title", func(s *CPUInputCheckpoint) { s.Dataset.Title = "Other title" }},
		{"dataset-license", func(s *CPUInputCheckpoint) { s.Dataset.LicenseName = "other-license" }},
		{"clear-create", func(s *CPUInputCheckpoint) { s.DatasetCreateStarted, s.CreateAcknowledged = false, false }},
		{"clear-ack", func(s *CPUInputCheckpoint) { s.CreateAcknowledged = false }},
	} {
		t.Run(test.name, func(t *testing.T) {
			next := completed.Clone()
			test.change(&next)
			if err := next.ValidateNext(completed, manifest); err == nil {
				t.Fatal("checkpoint regressed or rebound")
			}
		})
	}
	started := initial.Clone()
	started.Uploads[0].Started = true
	handled := started.Clone()
	handled.Uploads[0].Token, handled.Uploads[0].CreateURL = "token", "https://synthetic.invalid/upload"
	if err := handled.ValidateNext(initial, manifest); err == nil {
		t.Fatal("handle accepted before durable start intent")
	}
	finished := handled.Clone()
	finished.Uploads[0].Complete = true
	if err := finished.ValidateNext(started, manifest); err == nil {
		t.Fatal("completion accepted before durable handle")
	}
	readyToCreate := checkpointCompleteUploads(t, initial, manifest)
	ack := readyToCreate.Clone()
	ack.DatasetCreateStarted, ack.CreateAcknowledged = true, true
	if err := ack.ValidateNext(readyToCreate, manifest); err == nil {
		t.Fatal("create acknowledgment accepted before durable create intent")
	}
}
