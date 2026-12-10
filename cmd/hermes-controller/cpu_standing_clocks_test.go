package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestStandingCPUClockWireAbsenceNotNullOrZero(t *testing.T) {
	bounded := `{"service_id":"approved","member_limit":1,"stop_after_millis":1000,"terminate_after_millis":2000,"handoff_after_millis":3000}`
	var plan cpuStandingPlan
	if err := json.Unmarshal([]byte(bounded), &plan); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(plan)
	if err != nil || string(body) != bounded {
		t.Fatal("legacy standing configuration bytes changed", string(body), err)
	}
	if err := json.Unmarshal([]byte(`{"service_id":"approved","member_limit":1}`), &plan); err != nil {
		t.Fatal(err)
	}
	if plan.StopAfterMillis != 0 || plan.TerminateAfterMillis != 0 || plan.HandoffAfterMillis != 0 {
		t.Fatal("omission retained stale standing clocks")
	}
	for _, body := range []string{
		`{"service_id":"approved","member_limit":1,"stop_after_millis":1000}`,
		`{"service_id":"approved","member_limit":1,"stop_after_millis":0,"terminate_after_millis":0,"handoff_after_millis":0}`,
		`{"service_id":"approved","member_limit":1,"stop_after_millis":null,"terminate_after_millis":null,"handoff_after_millis":null}`,
		`{"service_id":"approved","member_limit":1,"STOP_AFTER_MILLIS":null}`,
		strings.TrimSuffix(bounded, "}") + `,"STOP_AFTER_MILLIS":0}`,
		strings.TrimSuffix(bounded, "}") + `,"unknown_clock_mode":true}`,
	} {
		var cfg cpuServiceConfig
		if err := json.Unmarshal([]byte(`{"standing":`+body+`}`), &cfg); err == nil {
			t.Fatal("invalid standing clock form survived service DTO", body)
		}
	}
}
