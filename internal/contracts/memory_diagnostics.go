package contracts

import (
	"encoding/json"
	"errors"
	"math"
	"time"
)

const MemoryDiagnosticsVersion = 1
const MemoryDiagnosticsPath = "diagnostics/memory-v1.json"
const MaxMemoryDiagnosticsBytes = 64 << 10

// MemoryDiagnosticValue distinguishes unavailable observations from measured zero.
// Partial is an explicitly incomplete observation, never an effective quota.
type MemoryDiagnosticValue struct {
	State string `json:"state"`
	Bytes *int64 `json:"bytes,omitempty"`
}

type MemoryDiagnosticCounter struct {
	State    string `json:"state"`
	Baseline *int64 `json:"baseline,omitempty"`
	Current  *int64 `json:"current,omitempty"`
	Delta    *int64 `json:"delta,omitempty"`
}

// Runtime memory is shared cgroup evidence, not a member OOM diagnosis or rights.
// ScopeID is an opaque identity, never a proc/cgroup path. Current and counters
// describe that group; a limiting ancestor can also include unrelated processes.
type MemoryRuntimeDiagnostics struct {
	ObservedAt         time.Time               `json:"observed_at"`
	BaselineObservedAt *time.Time              `json:"baseline_observed_at,omitempty"`
	Scope              string                  `json:"scope"`
	ScopeID            string                  `json:"scope_id,omitempty"`
	Ceiling            MemoryDiagnosticValue   `json:"ceiling"`
	Current            MemoryDiagnosticValue   `json:"current"`
	OOM                MemoryDiagnosticCounter `json:"oom"`
	OOMKill            MemoryDiagnosticCounter `json:"oom_kill"`
}

type MemoryProcessObservation struct {
	ObservedAt time.Time `json:"observed_at"`
	// Last durable grant, not causal attribution of all process memory to a unit.
	GrantIndex int                   `json:"grant_index"`
	Phase      string                `json:"phase"`
	RSS        MemoryDiagnosticValue `json:"rss"`
	HighWater  MemoryDiagnosticValue `json:"high_water"`
}

type MemoryMemberDiagnostics struct {
	AssignmentDigest string                    `json:"assignment_digest"`
	State            string                    `json:"state"`
	PID              int                       `json:"pid,omitempty"`
	StartTicks       uint64                    `json:"start_ticks,omitempty"`
	Latest           *MemoryProcessObservation `json:"latest,omitempty"`
	SampledPeak      *MemoryProcessObservation `json:"sampled_peak,omitempty"`
	LifetimePeak     MemoryDiagnosticValue     `json:"lifetime_peak"`
	PeakSource       string                    `json:"peak_source"`
}

// MemoryDiagnostics is an optional latest-only operational sidecar. It is NOT
// scientific output, a finite ACK, exit proof, enforcement or retry authority.
// Process observations cover only the owned leader, never a descendant tree.
type MemoryDiagnostics struct {
	SchemaVersion  int                       `json:"schema_version"`
	OwnerID        string                    `json:"owner_id"`
	BundleID       string                    `json:"bundle_id"`
	BundleDigest   string                    `json:"bundle_digest"`
	ExportRevision int64                     `json:"export_revision"`
	Sequence       int64                     `json:"sequence"`
	ObservedAt     time.Time                 `json:"observed_at"`
	SamplingMode   string                    `json:"sampling_mode"`
	ProcessScope   string                    `json:"process_scope"`
	State          string                    `json:"state"`
	Runtime        MemoryRuntimeDiagnostics  `json:"runtime"`
	Members        []MemoryMemberDiagnostics `json:"members"`
}

func memoryDiagnosticInvalid() error { return errors.New("invalid memory diagnostics") }
func (v MemoryDiagnosticValue) validate() bool {
	switch v.State {
	case "known", "partial":
		return v.Bytes != nil && *v.Bytes >= 0
	case "unavailable":
		return v.Bytes == nil
	}
	return false
}
func (c MemoryDiagnosticCounter) validate() bool {
	for _, value := range []*int64{c.Baseline, c.Current, c.Delta} {
		if value != nil && *value < 0 {
			return false
		}
	}
	switch c.State {
	case "known":
		return c.Baseline != nil && c.Current != nil && c.Delta != nil && *c.Current >= *c.Baseline && *c.Delta == *c.Current-*c.Baseline
	case "reset":
		return c.Baseline != nil && c.Current != nil && c.Delta == nil && *c.Current < *c.Baseline
	case "partial":
		return c.Delta == nil && ((c.Baseline == nil) != (c.Current == nil))
	case "unavailable":
		return c.Baseline == nil && c.Current == nil && c.Delta == nil
	}
	return false
}
func (o MemoryProcessObservation) validate() bool {
	if o.ObservedAt.IsZero() || o.GrantIndex < 0 || o.GrantIndex > MaxUnits || !o.RSS.validate() || !o.HighWater.validate() || o.RSS.State == "partial" || o.HighWater.State == "partial" {
		return false
	}
	switch o.Phase {
	case "start", "grant", "result", "exit":
	default:
		return false
	}
	return o.Phase != "start" || o.GrantIndex == 0
}
func (d MemoryDiagnostics) Validate() error {
	if d.SchemaVersion != MemoryDiagnosticsVersion || !id(d.OwnerID) || !SafeFiniteBundleID(d.BundleID) || !validDigest(d.BundleDigest) || d.ExportRevision < 1 || d.Sequence < 1 || d.ObservedAt.IsZero() || d.SamplingMode != "boundary_only" || d.ProcessScope != "owned_leader_only" || len(d.Members) == 0 || len(d.Members) > MaxFiniteMembers {
		return memoryDiagnosticInvalid()
	}
	switch d.State {
	case "active", "finished", "partial":
	default:
		return memoryDiagnosticInvalid()
	}
	r := d.Runtime
	if r.ObservedAt.IsZero() || r.BaselineObservedAt != nil && r.BaselineObservedAt.IsZero() || !r.Ceiling.validate() || !r.Current.validate() || !r.OOM.validate() || !r.OOMKill.validate() {
		return memoryDiagnosticInvalid()
	}
	switch r.Scope {
	case "unavailable":
		if r.Ceiling.State != "unavailable" || r.Current.State != "unavailable" || r.OOM.Current != nil || r.OOMKill.Current != nil {
			return memoryDiagnosticInvalid()
		}
		if r.ScopeID == "" && (r.OOM.State != "unavailable" || r.OOMKill.State != "unavailable" || r.BaselineObservedAt != nil) || r.ScopeID != "" && !validDigest(r.ScopeID) {
			return memoryDiagnosticInvalid()
		}
	case "limiting_cgroup_shared":
		if !validDigest(r.ScopeID) {
			return memoryDiagnosticInvalid()
		}
	default:
		return memoryDiagnosticInvalid()
	}
	if (r.OOM.Baseline != nil || r.OOMKill.Baseline != nil) && r.BaselineObservedAt == nil {
		return memoryDiagnosticInvalid()
	}
	seen := map[string]bool{}
	for _, m := range d.Members {
		if !validDigest(m.AssignmentDigest) || seen[m.AssignmentDigest] || m.PID < 0 || m.StartTicks > math.MaxInt64 || !m.LifetimePeak.validate() || m.LifetimePeak.State == "partial" {
			return memoryDiagnosticInvalid()
		}
		seen[m.AssignmentDigest] = true
		switch m.State {
		case "not_started", "observed", "unavailable", "interrupted", "exited":
		default:
			return memoryDiagnosticInvalid()
		}
		switch m.PeakSource {
		case "unavailable":
			if m.LifetimePeak.State != "unavailable" {
				return memoryDiagnosticInvalid()
			}
		case "proc_vm_hwm":
			if m.LifetimePeak.State != "known" {
				return memoryDiagnosticInvalid()
			}
		default:
			return memoryDiagnosticInvalid()
		}
		if m.LifetimePeak.State == "known" && (m.PID == 0 || m.StartTicks == 0) {
			return memoryDiagnosticInvalid()
		}
		if m.State == "observed" && (m.PID == 0 || m.StartTicks == 0) || m.State == "exited" && m.PID == 0 {
			return memoryDiagnosticInvalid()
		}
		if m.StartTicks != 0 && m.PID == 0 || m.State == "not_started" && (m.PID != 0 || m.StartTicks != 0 || m.Latest != nil || m.SampledPeak != nil || m.LifetimePeak.State != "unavailable") {
			return memoryDiagnosticInvalid()
		}
		for _, o := range []*MemoryProcessObservation{m.Latest, m.SampledPeak} {
			if o == nil {
				continue
			}
			if !o.validate() || (o.RSS.State == "known" || o.HighWater.State == "known") && (m.PID == 0 || m.StartTicks == 0) {
				return memoryDiagnosticInvalid()
			}
		}
		if m.SampledPeak != nil && m.SampledPeak.RSS.State != "known" {
			return memoryDiagnosticInvalid()
		}
	}
	body, err := json.Marshal(d)
	if err != nil || len(body) > MaxMemoryDiagnosticsBytes {
		return memoryDiagnosticInvalid()
	}
	return nil
}

// ValidateForEnvelope checks only original sealed identity/grants; observations
// never authorize changing that envelope or acquiring any execution rights.
func (d MemoryDiagnostics) ValidateForEnvelope(e FiniteBundleEnvelope) error {
	if err := d.Validate(); err != nil {
		return err
	}
	if err := e.Validate(); err != nil {
		return err
	}
	b := e.Bundle
	if b.KaggleCPU == nil || d.OwnerID != b.KaggleCPU.OwnerID || d.BundleID != b.BundleID || d.BundleDigest != e.BundleDigest || d.ExportRevision != b.ExportRevision {
		return memoryDiagnosticInvalid()
	}
	original := map[string]FiniteMember{}
	for _, m := range b.Members {
		original[m.AssignmentDigest] = m
	}
	for _, m := range d.Members {
		bound, ok := original[m.AssignmentDigest]
		if !ok {
			return memoryDiagnosticInvalid()
		}
		for _, o := range []*MemoryProcessObservation{m.Latest, m.SampledPeak} {
			if o != nil && o.GrantIndex > len(bound.Work.Assignment.Units) {
				return memoryDiagnosticInvalid()
			}
		}
	}
	return nil
}
