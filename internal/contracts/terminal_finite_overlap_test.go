package contracts

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestTerminalFiniteOverlapStrictRequestAndExplicitRiskConsent(t *testing.T) {
	base := UnitRepairRequest{SchemaVersion: 1, RequestID: "approval-nonce", RunID: "run", UnitID: "unit", SpecDigest: Hash([]byte("unit")), ExpectedInspectionToken: Hash([]byte("inspection")), GrantAttempts: 0, Reason: "missing-only completion with possible duplicate execution", TerminalFiniteOverlap: &TerminalFiniteOverlapApproval{AcceptDuplicateExecution: true, Owners: []TerminalFiniteOverlapOwner{{AssignmentID: "original", AssignmentDigest: Hash([]byte("assignment"))}}}}
	body, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	var decoded UnitRepairRequest
	if err = Decode(bytes.NewReader(body), &decoded); err != nil || decoded.Validate() != nil {
		t.Fatal("valid explicit approval failed codec", err)
	}
	for _, mode := range []string{"no-consent", "no-owners", "duplicate-owner", "wrong-digest", "grant", "minimum", "exclusive"} {
		t.Run(mode, func(t *testing.T) {
			var r UnitRepairRequest
			if err := Decode(bytes.NewReader(body), &r); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "no-consent":
				r.TerminalFiniteOverlap.AcceptDuplicateExecution = false
			case "no-owners":
				r.TerminalFiniteOverlap.Owners = nil
			case "duplicate-owner":
				r.TerminalFiniteOverlap.Owners = append(r.TerminalFiniteOverlap.Owners, r.TerminalFiniteOverlap.Owners[0])
			case "wrong-digest":
				r.TerminalFiniteOverlap.Owners[0].AssignmentDigest = "bad"
			case "grant":
				r.GrantAttempts = 1
			case "minimum":
				r.Minimum = &ResourceVector{CPUMilli: 1}
			case "exclusive":
				r.RequireExclusive = true
			}
			if err := r.Validate(); err == nil {
				t.Fatal("ambiguous overlap authority accepted")
			}
		})
	}
	for _, raw := range [][]byte{bytes.Replace(body, []byte(`"accept_duplicate_execution":true`), []byte(`"accept_duplicate_execution":true,"accept_duplicate_execution":false`), 1), bytes.Replace(body, []byte(`"accept_duplicate_execution":true`), []byte(`"accept_duplicate_execution":true,"unknown":true`), 1)} {
		if err := Decode(bytes.NewReader(raw), &decoded); err == nil {
			t.Fatal("duplicate/unknown overlap field accepted")
		}
	}
}
