package contracts_test

import (
	"encoding/json"
	"hermes/internal/contracts"
	"testing"
)

func TestResourcePolicyPositiveValidatorCPUAdmissionPreservesLegacyMetadata(t *testing.T) {
	p := contracts.ResourcePolicy{SchemaVersion: 1, Revision: 1, ControllerHostID: "host", Hosts: []contracts.HostApproval{{HostID: "host", Limits: contracts.ResourceVector{CPUMilli: 1000}}}, Profiles: []contracts.ResourceProfile{{ID: "profile", Allocation: contracts.Allocation{Resources: contracts.ResourceVector{CPUMilli: 1, MemoryBytes: 1, SpoolBytes: 1}}}}, TransferSlots: 1, ValidatorSlots: 1}
	body, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var historical contracts.ResourcePolicy
	if err = json.Unmarshal(body, &historical); err != nil || historical.Validate() != nil {
		t.Fatal("historical zero-CPU metadata became unreadable", err)
	}
	if historical.ValidateAdmission() == nil {
		t.Fatal("new zero-CPU validator policy admitted")
	}
	for _, cpu := range []int64{1, 125, 1000} {
		p.ValidatorReservation.CPUMilli = cpu
		if err := p.ValidateAdmission(); err != nil {
			t.Fatal("positive validator CPU rejected", cpu, err)
		}
	}
}
