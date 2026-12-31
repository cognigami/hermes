package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"
	"time"

	"hermes/internal/contracts"
)

// Stage a real pending candidate through the existing fixture's public paths.
// The fixture compiles the native synthetic validator; only its background
// validation loop is stopped so each test controls the exact acceptance boundary.
func validationCancelPending(t *testing.T, f *fixture, run string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	submission := oneSubmission(run)
	unit := &submission.Units[0]
	unit.UnitID = run + "-unit"
	unit.SpecDigest = contracts.Hash([]byte(unit.UnitID))
	submission.Packages[0].Units[0] = contracts.UnitRef{UnitID: unit.UnitID, SpecDigest: unit.SpecDigest}
	if err := f.operator.Do(ctx, "POST", "/v1/runs", submission, nil); err != nil {
		t.Fatal(err)
	}
	var work contracts.Work
	poll := contracts.PollRequest{SchemaVersion: 1, RequestID: run + "-poll", WorkerID: "local", SessionID: "validation-cancel-session"}
	if err := f.worker.Do(ctx, "POST", "/v1/poll", poll, &work); err != nil {
		t.Fatal(err)
	}
	if work.Assignment == nil || work.Assignment.RunID != run {
		t.Fatal("pending-candidate fixture did not receive its assignment", work)
	}
	receipt := contracts.Receipt{SchemaVersion: 1, RequestID: run + "-receipt", AssignmentID: work.Assignment.AssignmentID, WorkerID: poll.WorkerID, SessionID: poll.SessionID}
	if err := f.worker.Do(ctx, "POST", "/v1/receipt", receipt, nil); err != nil {
		t.Fatal(err)
	}
	candidate, data := singleCandidate(*work.Assignment, *unit)
	artifact := candidate.Files[0].Artifact
	if err := f.worker.Publish(ctx, artifact.Digest, artifact.Size, candidate.AssignmentID, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	receipt.RequestID = run + "-candidate"
	if err := f.worker.Do(ctx, "POST", "/v1/candidate", contracts.CandidateReport{Receipt: receipt, Candidate: candidate}, nil); err != nil {
		t.Fatal(err)
	}
	// Finish this synthetic producer's assignment without validating its result.
	// This permits the same fixture worker to stage the next independent case.
	receipt.RequestID = run + "-final"
	if err := f.worker.Do(ctx, "POST", "/v1/final", contracts.FinalReport{Receipt: receipt, Completed: []string{unit.UnitID}}, nil); err != nil {
		t.Fatal(err)
	}
	status, err := f.c.Status(ctx, run)
	if err != nil || status.Accepted != 0 || status.ValidationFailures != 0 {
		t.Fatal("fixture candidate was not pending validation", status, err)
	}
}

func ScenarioRunValidatorsCancellationCommitContract(t *testing.T, constructors HTTPConstructors) {
	f := setup(t, constructors)
	f.stopValidation() // Join the fixture's original loop before installing hooks.
	sentinel := errors.New("independent acceptance failure")
	mixed := errors.Join(context.Canceled, sql.ErrTxDone, sentinel)
	for _, tc := range []struct {
		name       string
		cancelHook bool
		failure    error
	}{
		{name: "cancel-before-real-commit", cancelHook: true},
		{name: "cancel-with-independent-failures", cancelHook: true, failure: mixed},
		{name: "transaction-error-without-cancellation", failure: sql.ErrTxDone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			validationCancelPending(t, f, tc.name)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			before, after := 0, 0
			f.c.testCommitBoundary = func(operation string, committed bool) error {
				if operation != "acceptance" {
					return nil
				}
				if committed {
					after++
					return nil
				}
				before++
				if tc.cancelHook {
					cancel()
				}
				return tc.failure
			}
			defer func() { f.c.testCommitBoundary = nil }()

			// invoke(ctx) has run and joined the actual native validator before
			// the hook cancels. A BeginTx(ctx) acceptance transaction cannot
			// commit once its context is canceled, regardless of whether SQL's
			// automatic rollback wins the race. No timing/sleep is needed.
			err := f.c.RunValidators(ctx)
			if before != 1 {
				t.Fatalf("acceptance-before-commit calls=%d want=1; returned=%v", before, err)
			}
			wantAccepted := 0
			if tc.failure == nil {
				if err != context.Canceled || after != 1 {
					t.Fatalf("normal cancellation lost the real commit: err=%v committed=%d", err, after)
				}
				wantAccepted = 1
			} else {
				if err != tc.failure || after != 0 {
					t.Fatalf("acceptance failure was normalized/committed: err=%v committed=%d", err, after)
				}
				if !errors.Is(err, sql.ErrTxDone) {
					t.Fatal("transaction failure disappeared", err)
				}
				if tc.cancelHook && (!errors.Is(err, context.Canceled) || !errors.Is(err, sentinel)) {
					t.Fatal("joined independent failure/cancellation disappeared", err)
				}
			}
			if tc.cancelHook && ctx.Err() != context.Canceled {
				t.Fatal("acceptance hook did not cancel its caller", ctx.Err())
			}
			if !tc.cancelHook && ctx.Err() != nil {
				t.Fatal("SQL error was accompanied by unintended cancellation", ctx.Err())
			}
			inspection, done := context.WithTimeout(context.Background(), 5*time.Second)
			defer done()
			status, statusErr := f.c.Status(inspection, tc.name)
			if statusErr != nil || status.Accepted != wantAccepted || status.ValidationFailures != 0 {
				t.Fatal("durable acceptance differs from actual commit outcome", status, statusErr)
			}
			resources, resourceErr := f.c.ResourceStatus(inspection, f.cfg.ResourcePolicy.ControllerHostID)
			if resourceErr != nil || len(resources.ControllerChildren) != 0 {
				t.Fatal("native validator was not joined before loop exit", resources.ControllerChildren, resourceErr)
			}
		})
	}

	t.Run("already-canceled-entry", func(t *testing.T) {
		const run = "already-canceled-entry"
		validationCancelPending(t, f, run)
		inspection, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		beforeStatus, err := f.c.Status(inspection, run)
		if err != nil {
			t.Fatal(err)
		}
		beforeResources, err := f.c.ResourceStatus(inspection, f.cfg.ResourcePolicy.ControllerHostID)
		if err != nil {
			t.Fatal(err)
		}
		boundaries := 0
		f.c.testCommitBoundary = func(operation string, _ bool) error {
			if operation == "acceptance" {
				boundaries++
			}
			return nil
		}
		defer func() { f.c.testCommitBoundary = nil }()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err = f.c.RunValidators(ctx); err != context.Canceled {
			t.Fatal("already-canceled entry did not return exact cancellation", err)
		}
		afterStatus, err := f.c.Status(inspection, run)
		if err != nil {
			t.Fatal(err)
		}
		afterResources, err := f.c.ResourceStatus(inspection, f.cfg.ResourcePolicy.ControllerHostID)
		if err != nil {
			t.Fatal(err)
		}
		// Even an operationally failed attempt would reach the acceptance
		// metadata boundary. Here no verdict, child claim or storage/resource
		// change is allowed; inspect through the existing public snapshots.
		if boundaries != 0 || beforeStatus != afterStatus || !reflect.DeepEqual(beforeResources, afterResources) {
			t.Fatal("already-canceled entry admitted validation work", boundaries, beforeStatus, afterStatus, beforeResources, afterResources)
		}
	})
}
