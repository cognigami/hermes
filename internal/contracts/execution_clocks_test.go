package contracts_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func clockStandingFixture() contracts.StandingCPUPlanRequest {
	return contracts.StandingCPUPlanRequest{SchemaVersion: 1, ServiceID: "standing", Ordinal: 1, ConfigurationDigest: contracts.Hash([]byte("configuration")), MemberLimit: 1, StopAfterMillis: 1000, TerminateAfterMillis: 2000, HandoffAfterMillis: 3000}
}
func clockPlanFixture() contracts.KaggleCPUPlanRequest {
	a := finiteFixture().Bundle.Members[0].Work.Assignment
	return contracts.KaggleCPUPlanRequest{SchemaVersion: 1, RequestID: "plan", BundleID: "abc", MemberLimit: 1, StopNewUnitsAt: a.StopNewUnitsAt, TerminateAt: a.TerminateAt, HandoffDeadline: a.HandoffDeadline}
}

func TestExecutionClocksLegacyCanonicalBytesAndDigests(t *testing.T) {
	// Captured from the original bounded types BEFORE omission support. These
	// fixtures protect complete wire identities, not just scientific unit IDs.
	s, b := kaggleFixture()
	b.KaggleCPU = &s
	cases := []struct {
		name         string
		value        any
		wire, digest string
	}{
		{"assignment", finiteFixture().Bundle.Members[0].Work.Assignment,
			`{"schema_version":1,"assignment_id":"assignment","run_id":"run","worker_id":"worker","session_id":"session","package_digest":"1398aa0d2e9eca45baaae4977b8848f1061c977f2b011d1fc85a2211fb1a114d","units":[{"unit_id":"finite-unit","spec_digest":"d4f02eaafd1a9e9de7d10972ca8e47fa7a985825c3c9c1e249c72683cb3e4f19"}],"runtime":"synthetic-v1","profile":"small","allocation":{"resources":{"cpu_milli":1000,"memory_bytes":67108864,"spool_bytes":8388608},"exclusive":false,"requires_hard_tree_memory":false},"policy_revision":1,"stop_new_units_at":"2026-01-01T00:00:00Z","terminate_at":"2026-01-01T00:01:00Z","handoff_deadline":"2026-01-01T00:02:00Z"}`,
			"7bca3737d24f1428b268c1c152f650bf2cef5ac24e5a6faaa3cdb950af273935"},
		{"profile", s.Profile,
			`{"schema_version":1,"id":"approved-kaggle-cpu","revision":1,"capacity":{"cpu_milli":4000,"memory_bytes":1073741824,"spool_bytes":134217728},"max_session_seconds":600,"goarch":"amd64","isa_baseline":"v1"}`,
			"fe70b1339290c7509a505c4b89519909125fb63b1a9aa0ddd8e2814b928a3567"},
		{"standing", clockStandingFixture(),
			`{"schema_version":1,"service_id":"standing","ordinal":1,"configuration_digest":"b7d64a9221007dfd5390f7df6cd5b8f3ea4f82faa1237141e35ebf161f5511a1","member_limit":1,"stop_after_millis":1000,"terminate_after_millis":2000,"handoff_after_millis":3000}`,
			"74dd71b8de0806c2aba1b82003b7bd7c66bd93e5d5c81f05c852f5551afae72c"},
		{"plan", clockPlanFixture(),
			`{"schema_version":1,"request_id":"plan","bundle_id":"abc","member_limit":1,"stop_new_units_at":"2026-01-01T00:00:00Z","terminate_at":"2026-01-01T00:01:00Z","handoff_deadline":"2026-01-01T00:02:00Z"}`,
			"c9e3bc8df0d1db4558caa8087a7da81b1350254398b9f22a657c2e22462a6243"},
		{"native_bundle", finiteFixture().Bundle, "", "4ab087d9e596986d2a602af1cee3293d279bae364f4708af8260c9b7efd0a3a8"},
		{"kaggle_bundle", b, "", "ff307ea713beb600daadd4be38586cda070aff7d9205214556d3129b48a09999"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, err := json.Marshal(tc.value)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wire != "" && string(body) != tc.wire {
				t.Fatal("legacy bytes changed", string(body))
			}
			digest, err := contracts.Digest(tc.value)
			if err != nil || digest != tc.digest {
				t.Fatal("legacy digest changed", digest, err)
			}
		})
	}
}

func TestExecutionClocksStrictWireOmissionAndFreshReceivers(t *testing.T) {
	s, _ := kaggleFixture()
	triplet := []string{"stop_new_units_at", "terminate_at", "handoff_deadline"}
	cases := []struct {
		name    string
		value   any
		fields  []string
		fresh   func() any
		omitted func(any) bool
	}{
		{"assignment", *finiteFixture().Bundle.Members[0].Work.Assignment, triplet, func() any { return &contracts.Assignment{} }, func(v any) bool { return v.(*contracts.Assignment).ExecutionClocksOmitted() }},
		{"plan", clockPlanFixture(), triplet, func() any { return &contracts.KaggleCPUPlanRequest{} }, func(v any) bool { return v.(*contracts.KaggleCPUPlanRequest).ExecutionClocksOmitted() }},
		{"profile", s.Profile, []string{"max_session_seconds"}, func() any { return &contracts.KaggleCPUProfile{} }, func(v any) bool { return v.(*contracts.KaggleCPUProfile).MaxSessionSeconds == 0 }},
		{"standing", clockStandingFixture(), []string{"stop_after_millis", "terminate_after_millis", "handoff_after_millis"}, func() any { return &contracts.StandingCPUPlanRequest{} }, func(v any) bool { return v.(*contracts.StandingCPUPlanRequest).ExecutionClocksOmitted() }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bounded, _ := json.Marshal(tc.value)
			var original map[string]json.RawMessage
			if err := json.Unmarshal(bounded, &original); err != nil {
				t.Fatal(err)
			}
			copyFields := func() map[string]json.RawMessage {
				m := map[string]json.RawMessage{}
				for k, v := range original {
					m[k] = v
				}
				return m
			}
			omitted := copyFields()
			for _, key := range tc.fields {
				delete(omitted, key)
			}
			body, _ := json.Marshal(omitted)
			reused := tc.fresh()
			if err := json.Unmarshal(bounded, reused); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(body, reused); err != nil || !tc.omitted(reused) {
				t.Fatal("omission retained stale receiver clocks", err)
			}
			canonical, _ := json.Marshal(reused)
			var output map[string]json.RawMessage
			json.Unmarshal(canonical, &output)
			for _, key := range tc.fields {
				if _, present := output[key]; present {
					t.Fatal("omission encoded a disabling value", key)
				}
			}
			for _, key := range tc.fields {
				for _, value := range []string{"null", "0", `"0001-01-01T00:00:00Z"`} {
					bad := copyFields()
					for _, field := range tc.fields {
						bad[field] = json.RawMessage(value)
					}
					encoded, _ := json.Marshal(bad)
					for _, decode := range []func([]byte, any) error{json.Unmarshal, func(b []byte, v any) error { return contracts.Decode(bytes.NewReader(b), v) }} {
						if decode(encoded, tc.fresh()) == nil {
							t.Fatal("explicit disabling value accepted", value)
						}
					}
				}
				if len(tc.fields) > 1 {
					bad := copyFields()
					delete(bad, key)
					encoded, _ := json.Marshal(bad)
					if json.Unmarshal(encoded, tc.fresh()) == nil {
						t.Fatal("partial clock triplet accepted", key)
					}
				}
				bad := map[string]json.RawMessage{}
				for k, v := range omitted {
					bad[k] = v
				}
				bad[strings.ToUpper(key)] = json.RawMessage("null")
				encoded, _ := json.Marshal(bad)
				if json.Unmarshal(encoded, tc.fresh()) == nil {
					t.Fatal("case alias bypassed presence proof")
				}
			}
			duplicate := strings.TrimSuffix(string(bounded), "}") + `,"` + strings.ToUpper(tc.fields[0]) + `":null}`
			if json.Unmarshal([]byte(duplicate), tc.fresh()) == nil {
				t.Fatal("direct Unmarshal accepted duplicate/case alias")
			}
			unknown := strings.TrimSuffix(string(body), "}") + `,"unexpected":true}`
			if json.Unmarshal([]byte(unknown), tc.fresh()) == nil {
				t.Fatal("direct Unmarshal accepted unknown field")
			}
		})
	}
}

func TestExecutionClocksContextualFixedKaggleOnlyAndUniformProfile(t *testing.T) {
	s, bundle := kaggleFixture()
	bundle.KaggleCPU = &s
	a := bundle.Members[0].Work.Assignment
	a.StopNewUnitsAt, a.TerminateAt, a.HandoffDeadline = time.Time{}, time.Time{}, time.Time{}
	bundle.Members[0].AssignmentDigest, _ = contracts.Digest(*a)
	if err := a.Validate(); err != nil {
		t.Fatal("structural omission rejected", err)
	}
	if err := bundle.Validate(); err == nil {
		t.Fatal("positive profile silently authorized omission")
	}
	s.Profile.MaxSessionSeconds = 0
	if err := bundle.Validate(); err != nil {
		t.Fatal("qualified uniform omission rejected", err)
	}
	body, _ := json.Marshal(bundle)
	var roundtrip contracts.FiniteBundle
	if err := contracts.Decode(bytes.NewReader(body), &roundtrip); err != nil || roundtrip.Validate() != nil {
		t.Fatal("omission roundtrip failed", err)
	}
	bundle.KaggleCPU = nil
	if err := bundle.Validate(); err == nil {
		t.Fatal("native bundle admitted clock omission")
	}
	bundle.KaggleCPU = &s
	clocked := *finiteFixture().Bundle.Members[0].Work.Assignment
	clocked.AssignmentID, clocked.RunID = "another-assignment", "another-run"
	member := bundle.Members[0]
	member.Work.Assignment = &clocked
	member.AssignmentDigest, _ = contracts.Digest(clocked)
	bundle.Members = append(bundle.Members, member)
	if err := bundle.Validate(); err == nil {
		t.Fatal("mixed member clock forms accepted")
	}
	request := clockPlanFixture()
	request.StopNewUnitsAt, request.TerminateAt, request.HandoffDeadline = time.Time{}, time.Time{}, time.Time{}
	if err := request.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := request.FiniteRequest().Validate(); err == nil {
		t.Fatal("public native finite export accepted clock omission")
	}
	partial := clocked
	partial.StopNewUnitsAt = time.Time{}
	if err := partial.Validate(); err == nil {
		t.Fatal("Go-constructed partial triplet accepted")
	}
}
