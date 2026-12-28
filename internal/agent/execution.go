package agent

import (
	"context"
	"errors"
	"fmt"
	"hermes/internal/contracts"
	"hermes/internal/platform"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"
)

func (r *runner) execute(ctx context.Context) (resultErr error) {
	r.terminalPersisted = false
	launched := false
	defer func() {
		if launched {
			return
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.j.ResourceStop == nil {
			r.j.LaunchFailed = true
		}
		r.j.GateClosed, r.j.Quiescent, r.j.Uncertain = true, true, false
		if resultErr != nil {
			r.j.OperationalReason = resultErr.Error()
			if len(r.j.OperationalReason) > 4096 {
				r.j.OperationalReason = r.j.OperationalReason[:4096]
			}
		}
		if err := r.save(); err != nil {
			resultErr = errors.Join(resultErr, err)
		} else {
			r.terminalPersisted = true
		}
	}()
	bounded, cancel, contextErr := r.executionContext(ctx)
	if contextErr != nil {
		return contextErr
	}
	defer cancel()
	if e := r.reserveInputs(ctx); e != nil {
		return e
	}
	if r.j.Finite != nil {
		if e := r.checkFiniteEnvironment(ctx); e != nil {
			return e
		}
	}
	a := r.j.Work.Assignment
	dir := filepath.Join(r.cfg.Root, "work")
	if e := os.MkdirAll(dir, 0700); e != nil {
		return e
	}
	output := filepath.Join(dir, "output")
	if e := os.MkdirAll(output, 0700); e != nil {
		return e
	}
	manifest := filepath.Join(dir, "manifest.json")
	local := struct {
		SchemaVersion int                   `json:"schema_version"`
		Assignment    *contracts.Assignment `json:"assignment"`
		Units         []contracts.Unit      `json:"units"`
	}{1, a, r.j.Work.Units}
	if e := durable(manifest, local); e != nil {
		return e
	}
	if e := durable(filepath.Join(dir, "package.json"), r.j.Work.Package); e != nil {
		return e
	}
	if e := r.stage(bounded, dir); e != nil {
		return e
	}
	if e := r.trackWorktree(); e != nil {
		return e
	}
	if e := r.checkOwnedSpool(); e != nil {
		return e
	}
	if r.j.Finite != nil {
		if e := r.checkFiniteEnvironment(ctx); e != nil {
			return e
		}
		ok, e := r.admission.try(r.j.Work.Assignment.AssignmentID)
		if e != nil {
			return e
		}
		if !ok {
			return errors.New("finite admission changed before launch")
		}
	}
	r.mu.Lock()
	if e := r.syntheticStopLocked("prepare"); e != nil {
		r.mu.Unlock()
		return e
	}
	open, gateErr := r.gateOpenLocked()
	if !open {
		r.j.Quiescent = true
		e := r.save()
		r.terminalPersisted = e == nil
		r.mu.Unlock()
		if e != nil {
			return e
		}
		return gateErr
	}
	r.j.ProcessStarted = true
	e := r.save()
	r.mu.Unlock()
	if e != nil {
		return e
	}
	args := append([]string{}, r.cfg.RuntimeArgv[1:]...)
	args = append(args, "--manifest", manifest, "--output", output)
	// All signals, including cancellation, go through the same owned-handle path.
	// CommandContext would silently install a second, unchecked Kill path.
	cmd := exec.Command(r.cfg.RuntimeArgv[0], args...)
	cmd.Dir = dir
	cpu := a.Allocation.Resources.CPUMilli
	if cpu == 0 {
		cpu = 1000
	}
	hints, envErr := platform.NativeThreadEnvironment(cpu)
	if envErr != nil {
		return envErr
	}
	cmd.Env = append([]string{"PATH=/usr/bin:/bin", "LANG=C", "LC_ALL=C"}, hints...)
	cmd.Env = append(cmd.Env, r.testEnvironment...)
	stdin, e := cmd.StdinPipe()
	if e != nil {
		return e
	}
	defer stdin.Close()
	stdout, e := cmd.StdoutPipe()
	if e != nil {
		return e
	}
	defer stdout.Close()
	logs := newJobLogs(ctx, a, r.cfg.Client)
	defer logs.Close()
	cmd.Stderr = logs
	if r.testStderr != nil {
		cmd.Stderr = r.testStderr
	}
	if e = cmd.Start(); e != nil {
		return e
	}
	launched = true
	stop := make(chan struct{})
	type enforcement struct {
		killDelivered bool
		err           error
	}
	monitor := make(chan enforcement, 1)
	go func() {
		killed, err := r.supervise(bounded, cmd, stop)
		if err != nil {
			r.mu.Lock()
			r.j.GateClosed = true
			r.j.OperationalReason = "enforcement uncertainty: " + err.Error()
			saveErr := r.save()
			r.mu.Unlock()
			if saveErr != nil {
				err = errors.Join(err, saveErr)
			}
		}
		// Interrupt protocol waits at termination too: successful signal delivery
		// still does not prove exit or guarantee that a pipe will reach EOF.
		stdin.Close()
		stdout.Close()
		monitor <- enforcement{killed, err}
	}()
	exit := make(chan error, 1)
	waitStarted, waited, monitorRead := false, false, false
	var waitErr, enforcementErr error
	killDelivered := false
	beginWait := func() {
		if !waitStarted {
			waitStarted = true
			go func() {
				if r.testWait != nil {
					exit <- r.testWait(cmd)
				} else {
					exit <- cmd.Wait()
				}
			}()
		}
	}
	// Registered before finalization: observe only after its owned Wait and
	// journal save release r.mu. Diagnostics never become exit/enforcement proof.
	defer func() { r.memoryExit(cmd.Process.Pid, waited && cmd.ProcessState != nil) }()
	defer func() {
		// No new grants while finalization owns the remaining observation window.
		r.mu.Lock()
		r.j.GateClosed = true
		r.mu.Unlock()
		close(stop)
		if !monitorRead {
			observed := <-monitor
			enforcementErr, killDelivered = observed.err, observed.killDelivered
		}
		if !waited {
			// Prefer already available owned proof before attempting another signal.
			select {
			case waitErr = <-exit:
				waited = true
			default:
			}
		}
		if !waited {
			if enforcementErr == nil && !killDelivered {
				enforcementErr = r.signal(cmd, syscall.SIGKILL)
				killDelivered = enforcementErr == nil
			}
			beginWait()
			if enforcementErr == nil && killDelivered {
				// TerminateAt bounds execution, not exit observation. Keep the one
				// Wait owned until the original handoff or earlier caller cancellation.
				waitErr, waited = joinLeafWait(ctx, a.HandoffDeadline, exit)
			} else {
				// Retain the existing short failed-enforcement observation bound;
				// positive exit cannot excuse the independent signal error.
				waitErr, waited = joinLeafWait(ctx, time.Now().Add(100*time.Millisecond), exit)
			}
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		// ProcessState is read only after receiving this owned Cmd.Wait result.
		// Copy/log errors can coexist with a positive OS exit observation.
		if !waited || cmd.ProcessState == nil {
			r.j.Uncertain = true
			r.j.GateClosed = true
			r.j.Quiescent = false
			reason := "enforcement uncertainty: leaf exit proof unavailable"
			if waited && waitErr != nil {
				reason = "enforcement uncertainty: wait failed: " + waitErr.Error()
			}
			if enforcementErr != nil {
				reason = "enforcement uncertainty: " + enforcementErr.Error()
			}
			if len(reason) > 4096 {
				reason = reason[:4096]
			}
			r.j.OperationalReason = reason
			resultErr = errors.Join(resultErr, errors.New(reason), enforcementErr, waitErr, ctx.Err())
			if err := r.save(); err != nil {
				resultErr = errors.Join(resultErr, err)
			}
			return
		}
		r.j.Quiescent = true
		// A typed stop deliberately terminates this owned leaf. Only the exact
		// primary stop plus successful cleanup delivery and its matching OS exit
		// is expected; a resource journal cannot excuse another primary/error.
		status, hasStatus := cmd.ProcessState.Sys().(syscall.WaitStatus)
		expectedResourceKill := resultErr == errResourceStopped && killDelivered && hasStatus && status.Signaled() && status.Signal() == syscall.SIGKILL
		// The final protocol wait can return this exact observed exit as its
		// primary error. Tag that origin before the duplicate-cause check; an
		// outer mixed error or caller cancellation must never become local.
		if _, observedExit := waitErr.(*exec.ExitError); observedExit && resultErr == waitErr && ctx.Err() == nil {
			resultErr = applicationError(waitErr)
		}
		if waitErr != nil && !expectedResourceKill && !errors.Is(resultErr, waitErr) {
			if _, exitFailure := waitErr.(*exec.ExitError); exitFailure {
				if _, app := resultErr.(*applicationFailure); app || resultErr == nil {
					resultErr = applicationError(errors.Join(resultErr, waitErr))
				} else {
					resultErr = errors.Join(resultErr, waitErr)
				}
			} else {
				resultErr = errors.Join(resultErr, waitErr)
			}
		}
		if ctx.Err() != nil {
			resultErr = errors.Join(resultErr, ctx.Err())
		}
		if resultErr != nil {
			reason := resultErr.Error()
			if r.j.Control.Revision > 0 {
				reason = "drain interruption"
			} else if bounded.Err() != nil {
				reason = "assignment deadline/cancellation"
			}
			if enforcementErr != nil {
				reason = "signal error with observed leaf exit: " + enforcementErr.Error()
			}
			if len(reason) > 4096 {
				reason = reason[:4096]
			}
			r.j.OperationalReason = reason
		}
		if enforcementErr != nil {
			resultErr = errors.Join(resultErr, enforcementErr)
		}
		if err := r.save(); err != nil {
			resultErr = errors.Join(resultErr, err)
		} else {
			r.terminalPersisted = true
		}
	}()
	r.memoryBoundary(cmd.Process.Pid, "start")
	reader := contracts.MessageReader(stdout)
	m, e := contracts.ReadMessage(reader)
	if e != nil || m.Type != "ready" {
		if e == nil {
			e = errors.New("unexpected application ready message")
		}
		return applicationError(fmt.Errorf("application ready: %w", e))
	}
	for _, u := range a.Units {
		if err := bounded.Err(); err != nil {
			if ctx.Err() == nil {
				return applicationError(err)
			}
			return err
		}
		granted, e := r.grant(u.UnitID)
		if e != nil {
			return e
		}
		if !granted {
			break
		}
		r.memoryBoundary(cmd.Process.Pid, "grant")
		if e = contracts.WriteMessage(stdin, contracts.Message{SchemaVersion: 1, Type: "execute_unit", UnitID: u.UnitID}); e != nil {
			return applicationError(e)
		}
		m, e = contracts.ReadMessage(reader)
		if e != nil {
			return applicationError(e)
		}
		if m.Type != "unit_result" || m.UnitID != u.UnitID {
			return applicationError(errors.New("unexpected unit result"))
		}
		r.memoryBoundary(cmd.Process.Pid, "result")
		candidate, e := r.collect(bounded, output, m.ManifestPath, u)
		if e != nil {
			return e
		}
		if e = r.persistCandidate(candidate); e != nil {
			return e
		}
		if e = r.trackWorktree(); e != nil {
			return e
		}
		if e = r.checkOwnedSpool(); e != nil {
			return e
		}
		if e = contracts.WriteMessage(stdin, contracts.Message{SchemaVersion: 1, Type: "published", UnitID: u.UnitID}); e != nil {
			return applicationError(e)
		}
	}
	if e = contracts.WriteMessage(stdin, contracts.Message{SchemaVersion: 1, Type: "finish"}); e != nil {
		return applicationError(e)
	}
	m, e = contracts.ReadMessage(reader)
	if e != nil || m.Type != "finished" {
		if e == nil {
			e = errors.New("missing finished")
		}
		return applicationError(e)
	}
	r.memoryBoundary(cmd.Process.Pid, "result")
	beginWait()
	select {
	case waitErr = <-exit:
		waited = true
		return waitErr
	case observed := <-monitor:
		monitorRead = true
		enforcementErr, killDelivered = observed.err, observed.killDelivered
		if enforcementErr != nil {
			return enforcementErr
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if bounded.Err() != nil {
			return applicationError(bounded.Err())
		}
		return nil
	case <-bounded.Done():
		if ctx.Err() == nil && bounded.Err() == context.DeadlineExceeded {
			return applicationError(bounded.Err())
		}
		return bounded.Err()
	}
}

// A boundary cannot discard a Wait result already ready for this owner. A Kill,
// EOF or missing process alone never supplies this synchronized observation.
func joinLeafWait(ctx context.Context, handoff time.Time, exit <-chan error) (error, bool) {
	observation := ctx
	cancel := func() {}
	if !handoff.IsZero() {
		observation, cancel = context.WithDeadline(ctx, handoff)
	}
	defer cancel()
	select {
	case err := <-exit:
		return err, true
	case <-observation.Done():
		select {
		case err := <-exit:
			return err, true
		default:
			return nil, false
		}
	}
}

// Only durable manifest records become visible to the independent publisher.
func (r *runner) persistCandidate(candidate contracts.Candidate) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.j.Candidates = append(r.j.Candidates, candidate)
	if e := r.save(); e != nil {
		r.j.Candidates = r.j.Candidates[:len(r.j.Candidates)-1]
		r.j.GateClosed = true
		return e
	}
	if r.finiteOutput != nil {
		if e := r.finiteOutput.candidate(r, candidate); e != nil {
			r.j.GateClosed = true
			return e
		}
	}
	return nil
}

func (r *runner) collect(ctx context.Context, output, path string, u contracts.UnitRef) (contracts.Candidate, error) {
	return r.collectExpected(ctx, output, path, u, "")
}

func (r *runner) collectExpected(ctx context.Context, output, path string, u contracts.UnitRef, expected string) (c contracts.Candidate, resultErr error) {
	root, e := os.OpenRoot(output)
	if e != nil {
		return c, e
	}
	defer func() {
		if err := root.Close(); err != nil {
			resultErr = errors.Join(resultErr, err)
		}
	}()
	c, e = r.candidateMetadata(root, path, u, expected)
	if e != nil {
		return c, e
	}
	for _, ref := range c.Files {
		if expected != "" {
			if err := closedRegularPath(root, ref.Path); err != nil {
				return c, err
			}
		}
		src, e := openRegular(root, ref.Path)
		if e != nil {
			return c, e
		}
		e = r.publishBlob(ctx, ref.Artifact.Digest, ref.Artifact.Size, src)
		if closeErr := src.Close(); closeErr != nil {
			return c, errors.Join(e, closeErr)
		}
		if e != nil {
			return c, e
		}
	}
	return c, nil
}

func (r *runner) candidateMetadata(root *os.Root, path string, u contracts.UnitRef, expected string) (c contracts.Candidate, resultErr error) {
	if expected != "" {
		if err := closedRegularPath(root, path); err != nil {
			return c, err
		}
	}
	f, e := openRegular(root, path)
	if e != nil {
		return c, e
	}
	e = contracts.Decode(f, &c)
	if e != nil {
		var fileError *os.PathError
		if !errors.As(e, &fileError) {
			e = applicationError(e)
		}
	}
	if closeErr := f.Close(); closeErr != nil {
		return c, errors.Join(e, closeErr)
	}
	if e != nil {
		return c, e
	}
	if e = c.Validate(); e != nil {
		return c, applicationError(e)
	}
	a := r.j.Work.Assignment
	if c.UnitID != u.UnitID || c.SpecDigest != u.SpecDigest || c.AssignmentID != a.AssignmentID || c.AttemptID != a.AssignmentID {
		return c, applicationError(errors.New("unbound candidate"))
	}
	if expected != "" {
		digest, err := contracts.Digest(c)
		if err != nil || digest != expected {
			return c, errors.New("closed candidate digest differs from confirmed selection")
		}
	}
	return c, nil
}
