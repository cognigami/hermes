package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"
	"time"
)

type workflowCancelIntent struct {
	input, output []byte
	request       string
	created       sql.NullString
}

func workflowCancelReadIntent(t *testing.T, c *Controller) workflowCancelIntent {
	t.Helper()
	var intent workflowCancelIntent
	if err := c.db.QueryRow(`SELECT input,output,request_id,created_run FROM workflow_intents WHERE workflow_id='workflow' AND from_stage=0`).Scan(&intent.input, &intent.output, &intent.request, &intent.created); err != nil {
		t.Fatal(err)
	}
	return intent
}

func workflowCancelAssertProgress(t *testing.T, f *workflowFixture, successors, intents int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	status, err := f.c.WorkflowStatus(ctx, "workflow")
	if err != nil || status.Stage != int64(successors) || status.SubmittedUnits != int64(1+successors) || status.State != "active" {
		t.Fatal("workflow progress differs from committed metadata", status, err)
	}
	for _, count := range []struct {
		query string
		want  int
	}{
		{`SELECT count(*) FROM runs`, 1 + successors},
		{`SELECT count(*) FROM run_units`, 1 + successors},
		{`SELECT count(*) FROM workflow_stages`, 1 + successors},
		{`SELECT count(*) FROM workflow_intents`, intents},
		{`SELECT count(*) FROM acceptances WHERE run_id='first'`, 1},
		{`SELECT count(*) FROM run_units WHERE run_id='second' AND unit_id='first-unit'`, 0},
		// The real compiled native adapter ran once and was joined before
		// either commit boundary. Replay must not execute it a second time.
		{`SELECT count(*) FROM validator_claims WHERE started=1 AND exited=1`, 1},
		{`SELECT count(*) FROM validator_claims WHERE exited=0`, 0},
	} {
		if got := workflowCount(t, f.c, count.query); got != count.want {
			t.Fatalf("metadata count %q = %d, want %d", count.query, got, count.want)
		}
	}
}

func TestWorkflowCancellationFinishesAdmittedMetadataOnly(t *testing.T) {
	for _, boundary := range []string{"workflow-intent", "request"} {
		t.Run(boundary, func(t *testing.T) {
			f := newWorkflowFixture(t, nil)
			workflowAccept(t, f, "first", f.decision)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			before, after := map[string]int{}, map[string]int{}
			var prematureCancellation error
			f.c.testCommitBoundary = func(operation string, committed bool) error {
				if operation != "workflow-intent" && operation != "request" {
					return nil
				}
				if committed {
					after[operation]++
					return nil
				}
				before[operation]++
				if operation == boundary {
					prematureCancellation = ctx.Err()
					cancel()
				}
				return nil
			}
			err := f.c.advanceWorkflow(ctx, f.approved, "workflow")
			f.c.testCommitBoundary = nil
			if prematureCancellation != nil || ctx.Err() != context.Canceled || before[boundary] != 1 || after[boundary] != 1 {
				t.Fatal("boundary did not cancel a live caller and really commit", prematureCancellation, ctx.Err(), before, after, err)
			}
			successors := 0
			if boundary == "workflow-intent" {
				if err != context.Canceled || before["request"] != 0 || after["request"] != 0 {
					t.Fatal("canceled caller admitted a new successor step", err, before, after)
				}
			} else {
				successors = 1
				if err != nil || before["workflow-intent"] != 1 || after["workflow-intent"] != 1 {
					t.Fatal("already-admitted successor metadata did not finish", err, before, after)
				}
			}
			workflowCancelAssertProgress(t, f, successors, 1)
			original := workflowCancelReadIntent(t, f.c)
			if original.request == "" || original.created.Valid != (successors == 1) {
				t.Fatal("intent/request creation binding was not retained", original.request, original.created)
			}

			// Reopen before resuming the intent-only case: its computed output
			// must survive cancellation without executing the native adapter again.
			if err = f.c.Close(); err != nil {
				t.Fatal(err)
			}
			f.c, err = Open(f.cfg)
			if err != nil {
				t.Fatal(err)
			}
			resume, done := context.WithTimeout(context.Background(), 5*time.Second)
			defer done()
			if err = f.c.InstallWorkflows(resume); err != nil {
				t.Fatal(err)
			}
			if retained := workflowCancelReadIntent(t, f.c); !reflect.DeepEqual(original, retained) {
				t.Fatal("reopen changed the committed input/output/request/created-run intent")
			}
			for i := 0; i < 2; i++ {
				if err = f.c.advanceWorkflow(resume, f.approved, "workflow"); err != nil {
					t.Fatal(err)
				}
			}
			workflowCancelAssertProgress(t, f, 1, 1)
			retained := workflowCancelReadIntent(t, f.c)
			if !bytes.Equal(original.input, retained.input) || !bytes.Equal(original.output, retained.output) || original.request != retained.request || !retained.created.Valid || retained.created.String != "second" {
				t.Fatal("resume rewrote the computed intent or created a different successor")
			}
		})
	}
}

func TestWorkflowCancellationPreservesCommitFailures(t *testing.T) {
	sentinel := errors.New("independent workflow commit failure")
	for _, boundary := range []string{"workflow-intent", "request"} {
		for _, mode := range []string{"sql-without-cancel", "mixed-advance", "mixed-service"} {
			t.Run(boundary+"/"+mode, func(t *testing.T) {
				f := newWorkflowFixture(t, nil)
				workflowAccept(t, f, "first", f.decision)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				var injected error = sql.ErrTxDone
				if mode != "sql-without-cancel" {
					injected = errors.Join(context.Canceled, sql.ErrTxDone, sentinel)
				}
				before, after := 0, 0
				var prematureCancellation error
				f.c.testCommitBoundary = func(operation string, committed bool) error {
					if operation != boundary {
						return nil
					}
					if committed {
						after++
						return nil
					}
					before++
					prematureCancellation = ctx.Err()
					if mode != "sql-without-cancel" {
						cancel()
					}
					return injected
				}
				var err error
				if mode == "mixed-service" {
					err = f.c.RunWorkflows(ctx, f.adapter)
				} else {
					err = f.c.advanceWorkflow(ctx, f.approved, "workflow")
				}
				f.c.testCommitBoundary = nil
				if err != injected || before != 1 || after != 0 || prematureCancellation != nil || !errors.Is(err, sql.ErrTxDone) {
					t.Fatal("commit failure was swallowed, normalized or committed", err, before, after, prematureCancellation)
				}
				if mode == "sql-without-cancel" {
					if ctx.Err() != nil {
						t.Fatal("SQL failure was replaced by caller cancellation", ctx.Err())
					}
				} else if ctx.Err() != context.Canceled || !errors.Is(err, context.Canceled) || !errors.Is(err, sentinel) {
					t.Fatal("canceled workflow lost an independent error sibling", err, ctx.Err())
				}
				intents := 0
				if boundary == "request" {
					intents = 1
				}
				workflowCancelAssertProgress(t, f, 0, intents)
			})
		}
	}
}

func TestWorkflowAlreadyCanceledEntryAdmitsNoWork(t *testing.T) {
	f := newWorkflowFixture(t, nil)
	workflowAccept(t, f, "first", f.decision)
	inspection, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	beforeStatus, err := f.c.WorkflowStatus(inspection, "workflow")
	if err != nil {
		t.Fatal(err)
	}
	beforeResources, err := f.c.ResourceStatus(inspection, f.cfg.ResourcePolicy.ControllerHostID)
	if err != nil {
		t.Fatal(err)
	}
	boundaries := 0
	f.c.testCommitBoundary = func(operation string, _ bool) error {
		if operation == "workflow-intent" || operation == "request" {
			boundaries++
		}
		return nil
	}
	defer func() { f.c.testCommitBoundary = nil }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err = f.c.advanceWorkflow(ctx, f.approved, "workflow"); err != context.Canceled {
		t.Fatal("already-canceled advance did not return exact cancellation", err)
	}
	if err = f.c.RunWorkflows(ctx, f.adapter); err != context.Canceled {
		t.Fatal("already-canceled service did not return exact cancellation", err)
	}
	afterStatus, err := f.c.WorkflowStatus(inspection, "workflow")
	if err != nil {
		t.Fatal(err)
	}
	afterResources, err := f.c.ResourceStatus(inspection, f.cfg.ResourcePolicy.ControllerHostID)
	if err != nil {
		t.Fatal(err)
	}
	beforeStatus.Elapsed, afterStatus.Elapsed = 0, 0 // Derived wall time is not durable mutation.
	if boundaries != 0 || !reflect.DeepEqual(beforeStatus, afterStatus) || !reflect.DeepEqual(beforeResources, afterResources) {
		t.Fatal("already-canceled entry changed workflow or resource metadata", boundaries, beforeStatus, afterStatus, beforeResources, afterResources)
	}
	for _, count := range []struct {
		query string
		want  int
	}{
		{`SELECT count(*) FROM runs`, 1},
		{`SELECT count(*) FROM run_units`, 1},
		{`SELECT count(*) FROM workflow_intents`, 0},
		{`SELECT count(*) FROM validator_claims`, 0},
	} {
		if got := workflowCount(t, f.c, count.query); got != count.want {
			t.Fatalf("already-canceled entry metadata count %q = %d want %d", count.query, got, count.want)
		}
	}
}
