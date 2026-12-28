package contracts_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func memoryContractFixture(t *testing.T) (contracts.MemoryDiagnostics, contracts.FiniteBundleEnvelope) {
	t.Helper()
	session, bundle := kaggleFixture()
	bundle.KaggleCPU = &session
	digest, err := contracts.Digest(bundle)
	if err != nil {
		t.Fatal(err)
	}
	envelope := contracts.FiniteBundleEnvelope{BundleDigest: digest, Bundle: bundle}
	value := int64(0)
	unknown := contracts.MemoryDiagnosticValue{State: "unavailable"}
	counter := contracts.MemoryDiagnosticCounter{State: "unavailable"}
	doc := contracts.MemoryDiagnostics{SchemaVersion: contracts.MemoryDiagnosticsVersion, OwnerID: session.OwnerID, BundleID: bundle.BundleID, BundleDigest: digest, ExportRevision: bundle.ExportRevision, Sequence: 1, ObservedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), SamplingMode: "boundary_only", ProcessScope: "owned_leader_only", State: "active", Runtime: contracts.MemoryRuntimeDiagnostics{ObservedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), Scope: "unavailable", Ceiling: unknown, Current: unknown, OOM: counter, OOMKill: counter}, Members: []contracts.MemoryMemberDiagnostics{{AssignmentDigest: bundle.Members[0].AssignmentDigest, State: "observed", PID: 42, StartTicks: 123, Latest: &contracts.MemoryProcessObservation{ObservedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), GrantIndex: 0, Phase: "start", RSS: contracts.MemoryDiagnosticValue{State: "known", Bytes: &value}, HighWater: unknown}, LifetimePeak: unknown, PeakSource: "unavailable"}}}
	if err := doc.ValidateForEnvelope(envelope); err != nil {
		t.Fatal(err)
	}
	return doc, envelope
}
func TestMemoryDiagnosticsBoundOriginalMemberGrantAndUnknown(t *testing.T) {
	doc, envelope := memoryContractFixture(t)
	before, _ := json.Marshal(envelope)
	body, _ := json.Marshal(doc)
	var decoded contracts.MemoryDiagnostics
	if err := contracts.Decode(strings.NewReader(string(body)), &decoded); err != nil || decoded.ValidateForEnvelope(envelope) != nil {
		t.Fatal("diagnostic roundtrip", err)
	}
	if decoded.Members[0].Latest.RSS.Bytes == nil || *decoded.Members[0].Latest.RSS.Bytes != 0 || decoded.Runtime.Ceiling.Bytes != nil {
		t.Fatal("measured zero became unknown or unknown became zero")
	}
	for _, mutate := range []func(*contracts.MemoryDiagnostics){
		func(d *contracts.MemoryDiagnostics) { d.SchemaVersion = 2 },
		func(d *contracts.MemoryDiagnostics) { d.OwnerID = "other" },
		func(d *contracts.MemoryDiagnostics) { d.BundleDigest = contracts.Hash([]byte("other")) },
		func(d *contracts.MemoryDiagnostics) { d.ExportRevision++ },
		func(d *contracts.MemoryDiagnostics) { d.Sequence = 0 },
		func(d *contracts.MemoryDiagnostics) { d.ProcessScope = "descendant_tree" },
		func(d *contracts.MemoryDiagnostics) {
			d.Members[0].AssignmentDigest = contracts.Hash([]byte("other member"))
		},
		func(d *contracts.MemoryDiagnostics) {
			d.Members[0].Latest.GrantIndex = len(envelope.Bundle.Members[0].Work.Assignment.Units) + 1
		},
		func(d *contracts.MemoryDiagnostics) { d.Members[0].StartTicks = 0 },
		func(d *contracts.MemoryDiagnostics) { d.Members = append(d.Members, d.Members[0]) },
		func(d *contracts.MemoryDiagnostics) { d.Members[0].PeakSource = "owned_wait" },
	} {
		var bad contracts.MemoryDiagnostics
		if err := json.Unmarshal(body, &bad); err != nil {
			t.Fatal(err)
		}
		mutate(&bad)
		if bad.ValidateForEnvelope(envelope) == nil {
			t.Fatal("unbound or unsupported diagnostic accepted")
		}
	}
	after, _ := json.Marshal(envelope)
	if string(before) != string(after) {
		t.Fatal("diagnostics mutated original scientific envelope")
	}
	if contracts.MemoryDiagnosticsPath != "diagnostics/memory-v1.json" || contracts.MaxMemoryDiagnosticsBytes != 64<<10 {
		t.Fatal("v1 transport path/bound changed")
	}
}
func TestMemoryDiagnosticsCounterResetAndStrictInput(t *testing.T) {
	doc, envelope := memoryContractFixture(t)
	before, current, delta := int64(8), int64(9), int64(1)
	doc.Runtime.Scope = "limiting_cgroup_shared"
	doc.Runtime.ScopeID = contracts.Hash([]byte("opaque scope"))
	doc.Runtime.BaselineObservedAt = &doc.Runtime.ObservedAt
	doc.Runtime.OOM = contracts.MemoryDiagnosticCounter{State: "known", Baseline: &before, Current: &current, Delta: &delta}
	if doc.ValidateForEnvelope(envelope) != nil {
		t.Fatal("valid shared counter delta rejected")
	}
	delta = 0
	if doc.Validate() == nil {
		t.Fatal("invented zero delta accepted")
	}
	current = 3
	doc.Runtime.OOM.State = "reset"
	doc.Runtime.OOM.Delta = nil
	if doc.Validate() != nil {
		t.Fatal("honest reset rejected")
	}
	doc.Runtime.OOM.State = "known"
	if doc.Validate() == nil {
		t.Fatal("reset became a measured delta")
	}
	body, _ := json.Marshal(doc)
	for _, suffix := range []string{`,"raw_path":"/private/cgroup"}`, `,"failure_message":"PRIVATE"}`} {
		var decoded contracts.MemoryDiagnostics
		if contracts.Decode(strings.NewReader(strings.TrimSuffix(string(body), "}")+suffix), &decoded) == nil {
			t.Fatal("unknown/raw field accepted")
		}
	}
}
