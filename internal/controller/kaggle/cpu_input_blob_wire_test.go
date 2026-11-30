package kaggle

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

func TestCPUBlobUploadRequestUsesExplicitDatasetFields(t *testing.T) {
	artifact := contracts.Artifact{Digest: contracts.Hash([]byte("input")), Size: 5, MediaType: "application/octet-stream"}
	request, err := newCPUBlobUploadRequest(artifact.Digest, artifact)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"type":"DATASET","name":"` + artifact.Digest + `","contentType":"application/octet-stream","contentLength":5}`
	if string(body) != want {
		t.Fatal("wire fields changed", string(body))
	}
	for _, name := range []string{"", ".", "..", "/input", "blobs/input", "a/../input", "input\x00"} {
		if _, err = newCPUBlobUploadRequest(name, artifact); err == nil {
			t.Fatal("non-file name accepted")
		}
	}
	artifact.Size = -1
	if _, err = newCPUBlobUploadRequest("input", artifact); err == nil {
		t.Fatal("invalid artifact accepted")
	}
	artifact.Size = 0
	request, err = newCPUBlobUploadRequest("empty", artifact)
	if err != nil {
		t.Fatal(err)
	}
	body, err = json.Marshal(request)
	if err != nil || !strings.Contains(string(body), `"contentLength":0`) {
		t.Fatal("zero size was omitted", err)
	}
}

func TestCPUBlobUploadResponseRequiresBoundedExplicitCapabilities(t *testing.T) {
	const target = "https://upload.synthetic.invalid/owned/SYNTHETIC_CAPABILITY?upload_id=synthetic"
	response, err := decodeCPUBlobUploadResponse(strings.NewReader(`{"token":"synthetic-token","createUrl":"` + target + `"}`))
	if err != nil {
		t.Fatal(err)
	}
	if response.Token != "synthetic-token" || response.CreateURL != target {
		t.Fatal("capability binding changed")
	}
	for _, body := range []string{
		`null`, `[]`, `{}`, `{"token":"synthetic-token"}`, `{"createUrl":"` + target + `"}`,
		`{"token":null,"createUrl":"` + target + `"}`,
		`{"token":"synthetic-token","createUrl":"` + target + `","unknown":true}`,
		`{"token":"first","token":"second","createUrl":"` + target + `"}`,
		`{"token":"synthetic-token","createUrl":"` + target + `"} {}`,
		`{"token":"` + strings.Repeat("x", contracts.MaxMetadataBytes) + `","createUrl":"` + target + `"}`,
	} {
		if _, err = decodeCPUBlobUploadResponse(strings.NewReader(body)); err == nil {
			t.Fatal("invalid upload response accepted")
		}
	}
	for _, target := range []string{"", "/relative", "http://upload.synthetic.invalid/cap", "file:///cap", "https:opaque", "https:///cap", "https://:443/cap", "https://user:secret@upload.synthetic.invalid/cap", "https://upload.synthetic.invalid/cap#fragment", "https://upload.synthetic.invalid:bad/cap"} {
		body, err := json.Marshal(cpuBlobUploadResponse{Token: "synthetic-token", CreateURL: target})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = decodeCPUBlobUploadResponse(strings.NewReader(string(body))); err == nil {
			t.Fatal("invalid upload target accepted")
		}
	}
}

type cpuInputErrorReader struct{ err error }

func (r cpuInputErrorReader) Read([]byte) (int, error) { return 0, r.err }

func TestCPUBlobUploadResponseErrorsRedactCapabilitiesAndPreserveCauses(t *testing.T) {
	const capability = "https://upload.synthetic.invalid/owned/SYNTHETIC_CAPABILITY"
	body := `{"` + capability + `":true}`
	_, err := decodeCPUBlobUploadResponse(strings.NewReader(body))
	if err == nil || strings.Contains(err.Error(), capability) || strings.Contains(err.Error(), "SYNTHETIC_CAPABILITY") {
		t.Fatal("decoder exposed a capability")
	}
	for _, cause := range []error{context.Canceled, io.ErrUnexpectedEOF, errors.Join(context.Canceled, io.ErrUnexpectedEOF)} {
		_, err = decodeCPUBlobUploadResponse(cpuInputErrorReader{err: cause})
		if err == nil || !errors.Is(err, cause) || err.Error() != "invalid CPU input upload response" {
			t.Fatal("decode/IO cause was dropped or exposed", err)
		}
	}
}
