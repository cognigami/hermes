package kaggle

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"

	"hermes/internal/contracts"
)

func cpuDatasetWireFixture(t *testing.T) (CPUInputManifest, CPUInputCheckpoint) {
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
	checkpoint := CPUInputCheckpoint{
		SchemaVersion:        1,
		Manifest:             contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/json"},
		Dataset:              CPUInputDatasetSpec{Owner: "owner", Slug: "hermes-input-fixture", Title: "Private synthetic inputs", LicenseName: "other"},
		DatasetCreateStarted: true,
	}
	for i := range manifest.Files {
		checkpoint.Uploads = append(checkpoint.Uploads, CPUInputUploadState{Started: true, Token: fmt.Sprintf("synthetic-token-%d", i), CreateURL: fmt.Sprintf("https://upload.synthetic.invalid/owned/file-%d", i), Complete: true})
	}
	if err = checkpoint.Validate(manifest); err != nil {
		t.Fatal(err)
	}
	return manifest, checkpoint
}

func TestCPUDatasetCreateRequestBindsPrivateFixedLayoutAndTokens(t *testing.T) {
	manifest, checkpoint := cpuDatasetWireFixture(t)
	before, err := json.Marshal(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	request, err := newCPUDatasetCreateRequest(manifest, checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	if request.OwnerSlug != checkpoint.Dataset.Owner || request.Slug != checkpoint.Dataset.Slug || request.Title != checkpoint.Dataset.Title || request.LicenseName != checkpoint.Dataset.LicenseName || !request.IsPrivate {
		t.Fatal("dataset intent or privacy changed")
	}
	if len(request.Files) != 1 || request.Files[0].Token != checkpoint.Uploads[0].Token || len(request.Directories) != 1 || request.Directories[0].Name != "blobs" || len(request.Directories[0].Files) != len(manifest.Files)-1 {
		t.Fatal("fixed input directory mapping changed")
	}
	for i, token := range request.Directories[0].Files {
		if token.Token != checkpoint.Uploads[i+1].Token {
			t.Fatal("upload token reordered or rebound")
		}
	}
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(body, &fields); err != nil {
		t.Fatal(err)
	}
	if string(fields["isPrivate"]) != "true" || len(fields) != 7 {
		t.Fatal("privacy must be explicit and creation must not add version/update fields")
	}
	request.Files[0].Token = "mutated-output"
	after, err := json.Marshal(checkpoint)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("wire builder mutated original checkpoint", err)
	}
}

func TestCPUDatasetCreateRequestRejectsMissingIntentOrIncompleteUploads(t *testing.T) {
	manifest, original := cpuDatasetWireFixture(t)
	for _, change := range []func(*CPUInputCheckpoint){
		func(c *CPUInputCheckpoint) { c.DatasetCreateStarted = false },
		func(c *CPUInputCheckpoint) { c.CreateAcknowledged = true },
		func(c *CPUInputCheckpoint) { c.Uploads[0].Complete = false },
		func(c *CPUInputCheckpoint) { c.Uploads[0].Token = "" },
		func(c *CPUInputCheckpoint) { c.Uploads = c.Uploads[:len(c.Uploads)-1] },
	} {
		checkpoint := original
		checkpoint.Uploads = append([]CPUInputUploadState(nil), original.Uploads...)
		change(&checkpoint)
		if _, err := newCPUDatasetCreateRequest(manifest, checkpoint); err == nil {
			t.Fatal("unready or already acknowledged creation accepted")
		}
	}
}
