// Package kaggle defines the managed-session provider boundary and implements
// the real Kaggle CPU transport. The fake native-Darwin provider is test-only.
package kaggle

import (
	"context"
	"errors"
	"hermes/internal/contracts"
	"io"
	"time"
)

const FakeNativeDarwin = "fake-native-darwin"
const MaxOutputEntries = 64

// CPUCapacityRefusal is the narrow decoded application-rejection policy, not
// HTTP429, generic absence, a CPU entitlement or evidence about input creation.
const CPUCapacityRefusal = "qualified_cpu_capacity_refusal"

// Ref always addresses an exact private version, never "latest".
type Ref struct {
	Owner   string `json:"owner"`
	Slug    string `json:"slug"`
	Version int64  `json:"version"`
	Private bool   `json:"private"`
}

func (r Ref) Validate() error {
	if r.Owner == "" || len(r.Owner) > 256 || r.Slug == "" || len(r.Slug) > 256 || r.Version < 1 || !r.Private {
		return errors.New("exact private provider version required")
	}
	return nil
}

type StagePlan struct {
	Key               string                         `json:"key"`
	Bundle            contracts.FiniteBundleEnvelope `json:"bundle"`
	WorkersPerSession int                            `json:"workers_per_session"`
}

func (p StagePlan) ValidateShape() error {
	if p.Key == "" || len(p.Key) > 256 || p.WorkersPerSession < 1 || p.WorkersPerSession > contracts.MaxFiniteMembers {
		return errors.New("invalid managed stage plan")
	}
	if e := p.Bundle.Validate(); e != nil {
		return e
	}
	return nil
}
func (p StagePlan) Validate() error {
	if e := p.ValidateShape(); e != nil {
		return e
	}
	for _, r := range p.Bundle.Bundle.RuntimeRefs {
		if r.GOOS != "darwin" {
			return errors.New("managed fake requires registered native Darwin")
		}
	}
	return nil
}

type StageResult struct {
	Key          string
	BundleDigest string
	Input        *Ref
	Ready        bool
	RetryAfter   time.Duration
}

func (r StageResult) Validate(p StagePlan) error {
	if r.Key != p.Key || r.BundleDigest != p.Bundle.BundleDigest || r.RetryAfter < 0 {
		return errors.New("staging identity mismatch")
	}
	if r.Input != nil {
		if e := r.Input.Validate(); e != nil {
			return e
		}
	}
	if r.Ready && r.Input == nil {
		return errors.New("staging upload acknowledgement is not readiness")
	}
	return nil
}

type SubmissionIntent struct {
	Key   string    `json:"key"`
	Stage StagePlan `json:"stage"`
	Input Ref       `json:"input"`
}

func (i SubmissionIntent) ValidateShape() error {
	if i.Key == "" || len(i.Key) > 256 {
		return errors.New("invalid submission key")
	}
	if e := i.Stage.ValidateShape(); e != nil {
		return e
	}
	return i.Input.Validate()
}
func (i SubmissionIntent) Validate() error {
	if e := i.ValidateShape(); e != nil {
		return e
	}
	return i.Stage.Validate()
}

type Disposition string

const (
	Unknown       Disposition = "unknown"
	Found         Disposition = "found"
	NotDispatched Disposition = "qualified_not_dispatched"
)

// NotDispatched is an explicit qualified guarantee that this intent cannot
// materialize an execution. A 429/404/timeout or empty listing is NOT that proof.
type SubmissionResult struct {
	Key                string
	BundleDigest       string
	Disposition        Disposition
	Execution          *Ref
	CandidateExecution *Ref // unverified exact hint ONLY; never running/terminal proof
	NoDispatchReason   string
	RetryAfter         time.Duration
}

func (r SubmissionResult) Validate(i SubmissionIntent) error {
	if r.Key != i.Key || r.BundleDigest != i.Stage.Bundle.BundleDigest || r.RetryAfter < 0 {
		return errors.New("submission identity mismatch")
	}
	if r.CandidateExecution != nil {
		if e := r.CandidateExecution.Validate(); e != nil {
			return e
		}
	}
	switch r.Disposition {
	case Found:
		if r.Execution == nil {
			return errors.New("missing exact execution version")
		}
		return r.Execution.Validate()
	case Unknown:
		if r.Execution != nil || r.NoDispatchReason != "" {
			return errors.New("ambiguous submission contradicts evidence")
		}
	case NotDispatched:
		if r.CandidateExecution != nil {
			return errors.New("non-dispatch contradicts exact execution candidate")
		}
		if r.Execution != nil || r.NoDispatchReason == "" || len(r.NoDispatchReason) > 1024 {
			return errors.New("unqualified non-dispatch claim")
		}
	default:
		return errors.New("unknown submission disposition")
	}
	return nil
}

// TerminalStatus is qualified exact-execution provider status, not a member
// outcome, resource-failure diagnosis or permission to retry a unit.
type TerminalStatus string

const (
	TerminalComplete           TerminalStatus = "COMPLETE"
	TerminalError              TerminalStatus = "ERROR"
	TerminalCancelAcknowledged TerminalStatus = "CANCEL_ACKNOWLEDGED"
)

func (s TerminalStatus) Valid() bool {
	return s == TerminalComplete || s == TerminalError || s == TerminalCancelAcknowledged
}

type Observation struct {
	Execution      Ref
	SubmissionKey  string
	BundleDigest   string
	Terminal       bool                  // external execution-slot bookkeeping ONLY; never child proof
	TerminalStatus TerminalStatus        // empty for legacy/fake observations with no qualified kind
	FailureReason  NotebookFailureReason // allowlisted notebook-level report, never arbitrary provider text
	RetryAfter     time.Duration
}

func (o Observation) Validate(ref Ref, key, digest string) error {
	if e := o.Execution.Validate(); e != nil {
		return e
	}
	if o.Execution != ref || o.SubmissionKey != key || o.BundleDigest != digest || o.RetryAfter < 0 || o.TerminalStatus != "" && (!o.Terminal || !o.TerminalStatus.Valid()) {
		return errors.New("observation does not address original exact execution")
	}
	if o.FailureReason != "" && (!o.Terminal || o.TerminalStatus != TerminalError || !o.FailureReason.Valid()) {
		return errors.New("observation has an unqualified notebook failure reason")
	}
	return nil
}

type OutputEntry struct {
	Path string
	// Nil means the provider did not supply a payload length. A pointer to
	// zero is a known empty file; absence never fabricates a byte count.
	Size *int64
}
type OutputPage struct {
	Entries    []OutputEntry
	Cursor     string
	Complete   bool
	RetryAfter time.Duration
}

func (p OutputPage) Validate() error {
	if len(p.Entries) > MaxOutputEntries || len(p.Cursor) > 4096 || p.RetryAfter < 0 {
		return errors.New("output page bound exceeded")
	}
	seen := map[string]bool{}
	for _, e := range p.Entries {
		if !contracts.ValidPath(e.Path) || (e.Size != nil && *e.Size < 0) || seen[e.Path] {
			return errors.New("invalid output entry")
		}
		seen[e.Path] = true
	}
	return nil
}

// Stage must ensure the SAME immutable stage key/private input version across
// retries, including ambiguous upload responses. Submit itself is NOT retried
// after uncertainty: ResolveSubmission must reconcile the original intent.
// Usable output entries may accompany an error (including rate limiting).
// OpenOutput exposes a stream, never permission to write unreserved local files.
// All operations must honor cancellation and return only when their IO stopped.
type Provider interface {
	Kind() string
	Stage(context.Context, StagePlan) (StageResult, error)
	Submit(context.Context, SubmissionIntent) (SubmissionResult, error)
	ResolveSubmission(context.Context, SubmissionIntent) (SubmissionResult, error)
	Observe(context.Context, Ref) (Observation, error)
	ListOutputs(context.Context, Ref, string) (OutputPage, error)
	OpenOutput(context.Context, Ref, string) (io.ReadCloser, error)
}
