package contracts

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func nativeConfirmation() NativeTerminationConfirmation {
	return NativeTerminationConfirmation{SchemaVersion: 1, RequestID: "confirmed-original-termination", WorkerID: "worker", SessionID: "original-session", AssignmentID: "original-assignment", AssignmentDigest: Hash([]byte("original assignment")), ExpectedJournalDigest: Hash([]byte("original journal")), ExecutionTerminated: true, EvidenceKind: "operator_exact_execution_terminated", Reason: "Synthetic externally confirmed termination, not a lock/deadline inference"}
}

func TestNativeClosedResultSelectionIsOptionalAndExact(t *testing.T) {
	p := nativeConfirmation()
	p.ClosedManifestPath = "closed/result.manifest.json"
	p.ClosedCandidateDigest = Hash([]byte("canonical candidate metadata"))
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*NativeTerminationConfirmation){
		func(p *NativeTerminationConfirmation) { p.ClosedCandidateDigest = "" },
		func(p *NativeTerminationConfirmation) { p.ClosedManifestPath = "" },
		func(p *NativeTerminationConfirmation) { p.ClosedManifestPath = "../outside.json" },
		func(p *NativeTerminationConfirmation) { p.ClosedManifestPath = "/absolute.json" },
		func(p *NativeTerminationConfirmation) { p.ClosedCandidateDigest = "not-a-digest" },
	} {
		bad := p
		change(&bad)
		if bad.Validate() == nil {
			t.Fatal("invalid closed selection accepted", bad.ClosedManifestPath)
		}
	}
}

func TestNativeTerminationConfirmationRequiresPositiveExactProof(t *testing.T) {
	proof := nativeConfirmation()
	if err := proof.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*NativeTerminationConfirmation){
		func(p *NativeTerminationConfirmation) { p.ExecutionTerminated = false },
		func(p *NativeTerminationConfirmation) { p.ExpectedJournalDigest = "unknown" },
		func(p *NativeTerminationConfirmation) { p.AssignmentDigest = "" },
		func(p *NativeTerminationConfirmation) { p.SessionID = "" },
		func(p *NativeTerminationConfirmation) { p.EvidenceKind = "deadline_expired" },
		func(p *NativeTerminationConfirmation) { p.EvidenceKind = "process_not_found" },
		func(p *NativeTerminationConfirmation) { p.Reason = " " },
		func(p *NativeTerminationConfirmation) { p.Reason = strings.Repeat("x", 4097) },
	} {
		bad := proof
		change(&bad)
		if err := bad.Validate(); err == nil {
			t.Fatal("unsupported/absent proof accepted")
		}
	}
	body, _ := json.Marshal(proof)
	for _, literal := range []string{"false", "null"} {
		bad := bytes.Replace(body, []byte(`"execution_terminated":true`), []byte(`"execution_terminated":`+literal), 1)
		var p NativeTerminationConfirmation
		if err := Decode(bytes.NewReader(bad), &p); err == nil && p.Validate() == nil {
			t.Fatal("missing positive termination assertion accepted")
		}
	}
	for _, extra := range []string{`"spool_irrecoverably_lost":true`, `"force":true`, `"terminate_at":"2099-01-01T00:00:00Z"`} {
		bad := append(append([]byte{}, body[:len(body)-1]...), []byte(","+extra+"}")...)
		var p NativeTerminationConfirmation
		if err := Decode(bytes.NewReader(bad), &p); err == nil {
			t.Fatal("unapproved override accepted")
		}
	}
}

func TestNativeTerminationOmissionPreservesLegacyReconcileBytes(t *testing.T) {
	r := ReconcileRequest{Receipt: Receipt{SchemaVersion: 1, RequestID: "original-report", WorkerID: "worker", SessionID: "session", AssignmentID: "assignment"}, Revision: 1, AssignmentDigest: Hash([]byte("assignment")), ProcessStarted: true, Started: []string{"unit"}, CandidateDigests: []string{}}
	body, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(body, []byte("termination")) {
		t.Fatal("legacy report acquired a proof/mode field")
	}
	var decoded ReconcileRequest
	if err := Decode(bytes.NewReader(body), &decoded); err != nil || decoded.Termination != nil {
		t.Fatal("legacy report changed", err)
	}
	proof := nativeConfirmation()
	r.Termination = &proof
	body, err = json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if err := Decode(bytes.NewReader(body), &decoded); err != nil || decoded.Termination == nil || *decoded.Termination != proof {
		t.Fatal("explicit proof did not round-trip", err)
	}
}
