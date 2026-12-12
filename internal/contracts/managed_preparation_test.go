package contracts

import (
	"bytes"
	"testing"
)

func TestManagedPreparationControlRequiresExplicitClosedAndRevision(t *testing.T) {
	for _, body := range []string{
		`{"schema_version":1,"request_id":"control","generation":"generation","expected_revision":0}`,
		`{"schema_version":1,"request_id":"control","generation":"generation","expected_revision":0,"closed":null}`,
		`{"schema_version":1,"request_id":"control","generation":"generation","closed":false}`,
		`{"schema_version":1,"request_id":"control","generation":"generation","expected_revision":null,"closed":false}`,
		`{"schema_version":1,"request_id":"control","generation":"generation","expected_revision":0,"closed":true,"closed":false}`,
		`{"schema_version":1,"request_id":"control","generation":"generation","expected_revision":0,"closed":false,"unknown":1}`,
	} {
		var r ManagedPreparationControl
		if err := Decode(bytes.NewReader([]byte(body)), &r); err == nil {
			t.Fatal("ambiguous control accepted", body)
		}
	}
	var r ManagedPreparationControl
	if err := Decode(bytes.NewReader([]byte(`{"schema_version":1,"request_id":"control","generation":"generation","expected_revision":0,"closed":false}`)), &r); err != nil || r.Closed == nil || *r.Closed {
		t.Fatal("explicit false not supported", err)
	}
}
