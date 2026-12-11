package contracts

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"
)

// ExecutionClocksOmitted describes the wire shape, not execution permission.
// Execution requires either exact fixed-Kaggle finite authority or original
// controller-attested connected native authority and matching native admission.
// Registered native finite exports still require their explicit bounds.
func (a Assignment) ExecutionClocksOmitted() bool {
	return executionClocksOmitted(a.StopNewUnitsAt, a.TerminateAt, a.HandoffDeadline)
}
func (r KaggleCPUPlanRequest) ExecutionClocksOmitted() bool {
	return executionClocksOmitted(r.StopNewUnitsAt, r.TerminateAt, r.HandoffDeadline)
}
func (r FiniteExportRequest) ExecutionClocksOmitted() bool {
	return executionClocksOmitted(r.StopNewUnitsAt, r.TerminateAt, r.HandoffDeadline)
}
func (r StandingCPUPlanRequest) ExecutionClocksOmitted() bool {
	return r.StopAfterMillis == 0 && r.TerminateAfterMillis == 0 && r.HandoffAfterMillis == 0
}
func executionClocksOmitted(stop, terminate, handoff time.Time) bool {
	return stop.IsZero() && terminate.IsZero() && handoff.IsZero()
}
func validateExecutionClocks(stop, terminate, handoff time.Time) error {
	if executionClocksOmitted(stop, terminate, handoff) {
		return nil
	}
	if stop.IsZero() || terminate.IsZero() || handoff.IsZero() || stop.After(terminate) || !terminate.Before(handoff) {
		return errors.New("complete ordered execution clocks or complete omission required")
	}
	return nil
}
func validateStandingClocks(stop, terminate, handoff int64) error {
	if stop == 0 && terminate == 0 && handoff == 0 {
		return nil
	}
	if stop < 1 || stop > terminate || terminate >= handoff || handoff > math.MaxInt64/int64(time.Millisecond) {
		return errors.New("complete ordered representable standing clocks or complete omission required")
	}
	return nil
}

// ValidateClockFields preserves absence versus explicit null/zero when decoding
// concrete clock-bearing contracts and the controller's standing approval DTO.
// Callers first strictly decode into a fresh alias and validate typed ordering.
// This is shape validation only, never local execution approval.
func ValidateClockFields(data []byte, omitted bool, fields ...string) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw == nil {
		return errors.New("clock-bearing record must be an object")
	}
	present := 0
	for key, value := range raw {
		for _, field := range fields {
			if strings.EqualFold(key, field) {
				if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
					return errors.New("execution clock null is not omission")
				}
				present++
			}
		}
	}
	if omitted && present != 0 || !omitted && present != len(fields) {
		return errors.New("execution clocks must be wholly absent or wholly nonzero")
	}
	return nil
}

func (a *Assignment) UnmarshalJSON(data []byte) error {
	type plain Assignment
	var value plain
	if err := decode(data, &value); err != nil {
		return err
	}
	if err := validateExecutionClocks(value.StopNewUnitsAt, value.TerminateAt, value.HandoffDeadline); err != nil {
		return err
	}
	result := Assignment(value)
	if err := ValidateClockFields(data, result.ExecutionClocksOmitted(), "stop_new_units_at", "terminate_at", "handoff_deadline"); err != nil {
		return err
	}
	*a = result
	return nil
}
func (r *KaggleCPUPlanRequest) UnmarshalJSON(data []byte) error {
	type plain KaggleCPUPlanRequest
	var value plain
	if err := decode(data, &value); err != nil {
		return err
	}
	if err := validateExecutionClocks(value.StopNewUnitsAt, value.TerminateAt, value.HandoffDeadline); err != nil {
		return err
	}
	result := KaggleCPUPlanRequest(value)
	if err := ValidateClockFields(data, result.ExecutionClocksOmitted(), "stop_new_units_at", "terminate_at", "handoff_deadline"); err != nil {
		return err
	}
	*r = result
	return nil
}
func (p *KaggleCPUProfile) UnmarshalJSON(data []byte) error {
	type plain KaggleCPUProfile
	var value plain
	if err := decode(data, &value); err != nil {
		return err
	}
	if value.MaxSessionSeconds < 0 || value.MaxSessionSeconds > math.MaxInt64/int64(time.Second) {
		return errors.New("invalid Kaggle profile lifetime")
	}
	if err := ValidateClockFields(data, value.MaxSessionSeconds == 0, "max_session_seconds"); err != nil {
		return err
	}
	*p = KaggleCPUProfile(value)
	return nil
}
func (r *StandingCPUPlanRequest) UnmarshalJSON(data []byte) error {
	type plain StandingCPUPlanRequest
	var value plain
	if err := decode(data, &value); err != nil {
		return err
	}
	if err := validateStandingClocks(value.StopAfterMillis, value.TerminateAfterMillis, value.HandoffAfterMillis); err != nil {
		return err
	}
	result := StandingCPUPlanRequest(value)
	if err := ValidateClockFields(data, result.ExecutionClocksOmitted(), "stop_after_millis", "terminate_after_millis", "handoff_after_millis"); err != nil {
		return err
	}
	*r = result
	return nil
}
