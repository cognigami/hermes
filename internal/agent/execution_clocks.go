package agent

import (
	"context"
	"errors"
	"hermes/internal/contracts"
	"path/filepath"
)

// Structural omission never authorizes execution. Recheck either the attested,
// registered native binding or the existing fixed finite binding at every gate.
func (r *runner) executionClocksOmitted() (bool, error) {
	a := r.j.Work.Assignment
	if a == nil || !a.ExecutionClocksOmitted() {
		return false, nil
	}
	if r.cfg.Client != nil {
		return r.nativeExecutionClocksOmitted()
	}
	deny := errors.New("omitted execution clocks require exact fixed Kaggle authority")
	if r.j.Finite == nil || r.finiteRuntime == nil || r.finiteOutput == nil || r.admission == nil || r.admission.kaggleCPU == nil || r.spool == nil {
		return false, deny
	}
	envelope := r.finiteOutput.envelope
	if err := envelope.Validate(); err != nil {
		return false, errors.Join(deny, err)
	}
	b := envelope.Bundle
	if b.KaggleCPU == nil || b.KaggleCPU.Profile.MaxSessionSeconds != 0 || r.admission.kaggleCPU.MaxSessionSeconds != 0 {
		return false, deny
	}
	if err := validateKaggleLocalApproval(b, r.admission.kaggleCPU); err != nil {
		return false, errors.Join(deny, err)
	}
	j := r.j.Finite
	if j.BundleID != b.BundleID || j.BundleDigest != envelope.BundleDigest || j.ExportRevision != b.ExportRevision || a.WorkerID != r.cfg.WorkerID || a.SessionID != r.cfg.SessionID || b.HostID != r.cfg.HostID {
		return false, deny
	}
	workDigest, err := contracts.Digest(r.j.Work)
	if err != nil {
		return false, err
	}
	matched := false
	for _, member := range b.Members {
		if member.Work.Assignment.AssignmentID == a.AssignmentID {
			expected, err := contracts.Digest(member.Work)
			if err != nil {
				return false, err
			}
			matched = expected == workDigest
			break
		}
	}
	if !matched {
		return false, deny
	}
	ref := r.finiteRuntime.Reference
	if ref.GOOS != "linux" || ref.GOARCH != b.KaggleCPU.Profile.GOARCH || ref.ISABaseline != b.KaggleCPU.Profile.ISABaseline {
		return false, deny
	}
	runtimeDigest, err := contracts.Digest(ref)
	if err != nil {
		return false, err
	}
	matched = false
	for _, approved := range b.RuntimeRefs {
		expected, err := contracts.Digest(approved)
		if err != nil {
			return false, err
		}
		if approved.Runtime == a.Runtime && expected == runtimeDigest {
			matched = true
			break
		}
	}
	if !matched {
		return false, deny
	}
	expected, err := kaggleFixedBindingWithMemoryVersion(envelope, r.finiteOutput.publication, r.finiteOutput.memoryDiagnosticsVersion)
	if err != nil {
		return false, err
	}
	file, err := openRegular(r.spool.fs, "kaggle-cpu-session.json")
	if err != nil {
		return false, errors.Join(deny, err)
	}
	var binding kaggleFixedSession
	decodeErr := contracts.Decode(file, &binding)
	closeErr := file.Close()
	if decodeErr != nil || closeErr != nil {
		return false, errors.Join(deny, decodeErr, closeErr)
	}
	if binding != expected {
		return false, deny
	}
	return true, nil
}

func (r *runner) executionContext(ctx context.Context) (context.Context, context.CancelFunc, error) {
	omitted, err := r.executionClocksOmitted()
	if err != nil {
		return nil, nil, err
	}
	if omitted {
		bounded, cancel := context.WithCancel(ctx)
		return bounded, cancel, nil
	}
	bounded, cancel := context.WithDeadline(ctx, r.j.Work.Assignment.TerminateAt)
	return bounded, cancel, nil
}

// validateNativeClockWork checks original local identities before requesting or
// consuming controller attestation. It is not itself execution permission and
// does not need resource initialization (startup reconciles before registration).
func (r *runner) validateNativeClockWork() error {
	a := r.j.Work.Assignment
	if a == nil || !a.ExecutionClocksOmitted() || r.cfg.Client == nil || r.cfg.Client.HTTP == nil || r.j.Finite != nil || r.finiteRuntime != nil || r.finiteOutput != nil || a.WorkerID != r.cfg.WorkerID || a.SessionID != r.cfg.SessionID || a.Runtime != r.cfg.Runtime || r.cfg.HostID == "" || r.cfg.Profile == "" {
		return errors.New("omitted native clocks require original connected identity")
	}
	if err := validateWork(r.j.Work); err != nil {
		return err
	}
	if err := validateWorkAllocation(r.j.Work); err != nil {
		return err
	}
	if r.j.Work.Budget.Approval.HostID != r.cfg.HostID || r.j.Work.Budget.Approval.WorkerID != r.cfg.WorkerID {
		return errors.New("omitted native clocks require original issued host budget")
	}
	return nil
}

func (r *runner) nativeExecutionClocksOmitted() (bool, error) {
	if err := r.validateNativeClockWork(); err != nil {
		return false, err
	}
	a := r.j.Work.Assignment
	digest, err := contracts.Digest(*a)
	if err != nil {
		return false, err
	}
	deny := errors.New("omitted native clocks require controller attestation and registered native allocation")
	if r.j.NativeClockAssignmentDigest != digest || r.spool == nil || r.admission == nil || r.admission.kaggleCPU != nil || r.admission.spool != r.spool || filepath.Join(r.admission.root, "active", contracts.Hash([]byte(a.AssignmentID))) != r.cfg.Root {
		return false, deny
	}
	r.admission.mu.Lock()
	defer r.admission.mu.Unlock()
	entry, ok := r.admission.entries[a.AssignmentID]
	budget := r.admission.budget
	if !ok || budget.Approval.HostID != r.cfg.HostID || budget.Approval.WorkerID != r.cfg.WorkerID || entry.allocation != a.Allocation {
		return false, deny
	}
	issued, err := contracts.Digest(entry.issued)
	if err != nil {
		return false, err
	}
	expected, err := contracts.Digest(*r.j.Work.Budget)
	if err != nil {
		return false, err
	}
	if issued != expected {
		return false, deny
	}
	return true, nil
}

func validateConnectedWork(w contracts.Work) error {
	// Accept structural omission for retained receive/reconciliation. Execution
	// additionally requires positive controller attestation and native admission.
	return validateWork(w)
}
