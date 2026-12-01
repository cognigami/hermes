package contracts

import (
	"errors"
	"math"
	"strings"
	"time"
)

// StandingCPUPlanRequest authorizes one ordinal's fresh finite seal, not a
// renewal of any existing assignment. MaxSealedBatches counts all committed
// seals, including later refusals; absence means no cumulative seal cap.
// ConfigurationDigest binds the trusted, nonsecret static deployment template.
type StandingCPUPlanRequest struct {
	SchemaVersion        int        `json:"schema_version"`
	ServiceID            string     `json:"service_id"`
	Ordinal              int64      `json:"ordinal"`
	ConfigurationDigest  string     `json:"configuration_digest"`
	MemberLimit          int        `json:"member_limit"`
	StopAfterMillis      int64      `json:"stop_after_millis"`
	TerminateAfterMillis int64      `json:"terminate_after_millis"`
	HandoffAfterMillis   int64      `json:"handoff_after_millis"`
	DispatchUntil        *time.Time `json:"dispatch_until,omitempty"`
	MaxSealedBatches     *int64     `json:"max_sealed_batches,omitempty"`
}

func (r StandingCPUPlanRequest) Validate() error {
	if r.SchemaVersion != Version || r.ServiceID == "" || len(r.ServiceID) > 256 || strings.ContainsAny(r.ServiceID, "\x00\r\n") || r.Ordinal < 1 || !validDigest(r.ConfigurationDigest) || r.MemberLimit < 1 || r.MemberLimit > MaxFiniteMembers {
		return errors.New("invalid standing CPU identity or member limit")
	}
	if r.StopAfterMillis < 1 || r.StopAfterMillis > r.TerminateAfterMillis || r.TerminateAfterMillis >= r.HandoffAfterMillis || r.HandoffAfterMillis > math.MaxInt64/int64(time.Millisecond) {
		return errors.New("explicit ordered representable standing CPU durations required")
	}
	if r.DispatchUntil != nil && r.DispatchUntil.IsZero() || r.MaxSealedBatches != nil && *r.MaxSealedBatches < 1 {
		return errors.New("invalid optional standing CPU approval cutoff or seal cap")
	}
	return nil
}
