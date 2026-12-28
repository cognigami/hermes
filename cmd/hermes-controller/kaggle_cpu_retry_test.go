package main

import (
	"bytes"
	"encoding/json"
	"testing"

	"hermes/internal/contracts"
)

func TestKaggleCPUPlanningOrdinaryInterruptedRetryIsLocalAndDefaultDisabled(t *testing.T) {
	cfg := kpcConfig(contracts.FiniteRuntimeRef{})
	absent, err := loadKaggleCPUPlanningConfig(bytes.NewReader(kpcBytes(t, cfg, nil)))
	if err != nil || absent.retryPolicy != nil {
		t.Fatal("old planning configuration silently enabled retry policy", err)
	}
	valid := map[string]any{
		"enabled":          true,
		"scopes":           []any{map[string]any{"service_id": "original-failed-service", "configuration_digest": contracts.Hash([]byte("original-template")), "run_ids": []string{"original-run"}, "max_total_attempts": 2}},
		"memory_isolation": map[string]any{"profile_ids": []string{"already-approved-exclusive"}, "max_isolated_seals_per_unit": 1, "unknown_classification": "isolate"},
	}
	body := kpcBytes(t, cfg, func(value map[string]any) { value["ordinary_interrupted_retry"] = valid })
	parsed, err := loadKaggleCPUPlanningConfig(bytes.NewReader(body))
	if err != nil || parsed.retryPolicy == nil || !parsed.retryPolicy.Enabled || parsed.retryPolicy.Scopes[0].MaxTotalAttempts != 2 || parsed.retryPolicy.MemoryIsolation.UnknownClassification != "isolate" {
		t.Fatal("explicit bounded local retry approval lost", err)
	}
	if parsed.managed != absent.managed || !bytes.Equal(encodedKPC(t, parsed.profile), encodedKPC(t, absent.profile)) {
		t.Fatal("C approval changed frozen worker/profile approval")
	}
	for _, policy := range []any{
		nil,
		true,
		map[string]any{},
		map[string]any{"enabled": nil},
		map[string]any{"enabled": true},
		map[string]any{"enabled": false, "grant_attempts": 1},
		map[string]any{"enabled": true, "scopes": []any{map[string]any{"service_id": "source", "configuration_digest": contracts.Hash(nil), "max_total_attempts": 0}}},
		map[string]any{"enabled": true, "scopes": []any{map[string]any{"service_id": "source", "configuration_digest": contracts.Hash(nil), "max_total_attempts": 2, "run_ids": nil}}},
	} {
		body := kpcBytes(t, cfg, func(value map[string]any) { value["ordinary_interrupted_retry"] = policy })
		if _, err := loadKaggleCPUPlanningConfig(bytes.NewReader(body)); err == nil {
			encoded, _ := json.Marshal(policy)
			t.Fatal("unsafe/null policy accepted", string(encoded))
		}
	}
	disabled, err := loadKaggleCPUPlanningConfig(bytes.NewReader(kpcBytes(t, cfg, func(value map[string]any) { value["ordinary_interrupted_retry"] = map[string]any{"enabled": false} })))
	if err != nil || disabled.retryPolicy == nil || disabled.retryPolicy.Enabled {
		t.Fatal("explicit disabled local policy rejected", err)
	}
}
