package contracts

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestNativeClockAuthorityDoesNotChangeLegacyReconcileReply(t *testing.T) {
	body, err := json.Marshal(ReconcileResult{SchemaVersion: 1, State: "owned"})
	if err != nil || string(body) != `{"schema_version":1,"state":"owned"}` {
		t.Fatal("legacy reply changed", string(body), err)
	}
	for _, body := range []string{`{"schema_version":1,"state":"owned"}`, `{"schema_version":1,"state":"owned","native_clock_omission":false}`, `{"schema_version":1,"state":"owned","native_clock_omission":null}`} {
		var r ReconcileResult
		if err := Decode(bytes.NewBufferString(body), &r); err != nil || r.NativeClockOmission {
			t.Fatal("missing/nonpositive reply granted native omission", err)
		}
	}
	var r ReconcileResult
	if err := Decode(bytes.NewBufferString(`{"schema_version":1,"state":"owned","native_clock_omission":true}`), &r); err != nil || !r.NativeClockOmission {
		t.Fatal("positive attestation missing", err)
	}
	body, err = json.Marshal(r)
	if err != nil || !bytes.Contains(body, []byte(`"native_clock_omission":true`)) {
		t.Fatal("positive attestation lost", string(body), err)
	}
}
