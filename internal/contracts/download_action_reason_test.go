package contracts

import "testing"

func TestDownloadActionRecognizedAdvisoryReasonsKeepIdentity(t *testing.T) {
	original := actionContractFixture("manual_saved_outputs")
	for _, reason := range []string{"operator_requested", "collection_http429"} {
		a := original
		a.ReasonCode = reason
		if a.Validate() != nil || a.Identity() != original.ID {
			t.Fatal("recognized download trigger changed its immutable identity")
		}
	}
	invalid := original
	invalid.ReasonCode = "last_error_says429"
	if invalid.Validate() == nil {
		t.Fatal("unrecognized download trigger accepted")
	}
	cancel := actionContractFixture("manual_cancel_execution")
	cancel.ReasonCode = "collection_http429"
	if cancel.Validate() == nil {
		t.Fatal("download trigger weakened fixed cancellation reason")
	}
}
