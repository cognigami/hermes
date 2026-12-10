package agent

import (
	"context"
	"errors"
	"hermes/internal/contracts"
)

// Structural omission never authorizes execution. Recheck the fixed finite
// binding at start/grant, including a recovered receipt that once had Finite=nil.
func (r *runner) executionClocksOmitted() (bool, error) {
	a := r.j.Work.Assignment
	if a == nil || !a.ExecutionClocksOmitted() {
		return false, nil
	}
	deny := errors.New("omitted execution clocks require exact fixed Kaggle authority")
	if r.cfg.Client != nil || r.j.Finite == nil || r.finiteRuntime == nil || r.finiteOutput == nil || r.admission == nil || r.admission.kaggleCPU == nil || r.spool == nil {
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
	expected, err := kaggleFixedBinding(envelope, r.finiteOutput.publication)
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

func validateConnectedWork(w contracts.Work) error {
	if err := validateWork(w); err != nil {
		return err
	}
	if w.Assignment != nil && w.Assignment.ExecutionClocksOmitted() {
		return errors.New("connected execution requires original execution clocks")
	}
	return nil
}
