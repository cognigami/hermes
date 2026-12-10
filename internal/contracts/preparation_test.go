package contracts

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func preparationCancelRequest() PreparationCancelRequest {
	index := 0
	return PreparationCancelRequest{SchemaVersion: 1, RequestID: "cancel-original", OwnerID: "managed-original", ExpectedInspectionToken: Hash([]byte("original inspection")), UploadIndex: &index, ExpectedOrigin: "https://www.googleapis.com", Reason: "Cancel the retained interrupted original upload"}
}

func TestPreparationCancelRequiresExplicitIndexAndOrigin(t *testing.T) {
	r := preparationCancelRequest()
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*PreparationCancelRequest){
		func(r *PreparationCancelRequest) { r.UploadIndex = nil },
		func(r *PreparationCancelRequest) { index := -1; r.UploadIndex = &index },
		func(r *PreparationCancelRequest) { r.ExpectedInspectionToken = "unknown" },
		func(r *PreparationCancelRequest) { r.OwnerID = "owner/nested" },
		func(r *PreparationCancelRequest) { r.SchemaVersion = 0 },
		func(r *PreparationCancelRequest) { r.Reason = " " },
		func(r *PreparationCancelRequest) { r.Reason = strings.Repeat("x", 4097) },
	} {
		bad := r
		change(&bad)
		if err := bad.Validate(); err == nil {
			t.Fatal("invalid cancellation request accepted", bad.UploadIndex)
		}
	}
	for _, origin := range []string{"", "http://www.googleapis.com", "https://user:secret@www.googleapis.com", "https://www.googleapis.com/upload", "https://www.googleapis.com?upload_id=PRIVATE", "https://www.googleapis.com?", "https://www.googleapis.com#PRIVATE"} {
		bad := r
		bad.ExpectedOrigin = origin
		if err := bad.Validate(); err == nil {
			t.Fatal("origin allowed a capability or non-HTTPS location")
		}
	}
	for _, index := range []string{"null", "-1"} {
		body, _ := json.Marshal(r)
		body = bytes.Replace(body, []byte(`"upload_index":0`), []byte(`"upload_index":`+index), 1)
		var decoded PreparationCancelRequest
		if err := Decode(bytes.NewReader(body), &decoded); err == nil {
			if err := decoded.Validate(); err == nil {
				t.Fatal("missing/negative upload index became original slot0")
			}
		}
	}
}

func TestPreparationRequestBodiesRejectUnapprovedControlFields(t *testing.T) {
	for _, extra := range []string{`"create_url":"PRIVATE-CAPABILITY"`, `"resume":true`, `"new_owner":"replacement"`, `"stop_new_units_at":"2099-01-01T00:00:00Z"`, `"force":true`} {
		body, _ := json.Marshal(preparationCancelRequest())
		body = append(body[:len(body)-1], []byte(","+extra+"}")...)
		var r PreparationCancelRequest
		if err := Decode(bytes.NewReader(body), &r); err == nil {
			t.Fatal("unsupported recovery override accepted")
		}
	}
	r := PreparationRetireRequest{SchemaVersion: 1, RequestID: "retire-original", OwnerID: "managed-original", ExpectedInspectionToken: Hash([]byte("inspection")), Reason: "Explicitly abandon never-submitted preparation"}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	r.Reason = ""
	if err := r.Validate(); err == nil {
		t.Fatal("retirement lost explicit human reason")
	}
}
