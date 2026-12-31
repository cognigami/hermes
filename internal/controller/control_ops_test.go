package controller

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func controlOperationFixture(t *testing.T, kind string) (*Controller, func(context.Context, bool) ([]byte, error), func() bool) {
	t.Helper()
	c, _ := ingressFixture(t)
	a := ingressAssignment(t, c, "control-operation")
	receipt := operationReceipt(a, kind)
	switch kind {
	case "control":
		request := contracts.ControlRequest{SchemaVersion: 1, RequestID: kind, TargetKind: "run", TargetID: a.RunID, Action: "drain", TerminateAt: a.TerminateAt}
		return c, func(ctx context.Context, changed bool) ([]byte, error) {
				r := request
				if changed {
					r.Action = "resume"
				}
				return c.RequestControl(ctx, r)
			}, func() bool {
				return ingressCount(t, c, "target_controls") == 1 && ingressCount(t, c, "assignment_controls") == 1
			}
	case "ack":
		if _, err := c.RequestControl(context.Background(), contracts.ControlRequest{SchemaVersion: 1, RequestID: "prepare-control", TargetKind: "run", TargetID: a.RunID, Action: "drain", TerminateAt: a.TerminateAt}); err != nil {
			t.Fatal(err)
		}
		request := contracts.ControlAck{Receipt: receipt, Revision: 1}
		return c, func(ctx context.Context, changed bool) ([]byte, error) {
				r := request
				if changed {
					r.Revision++
				}
				return c.AcknowledgeControl(ctx, r)
			}, func() bool {
				var acked int
				if err := c.db.QueryRow("SELECT acked FROM assignment_controls WHERE assignment_id=?", a.AssignmentID).Scan(&acked); err != nil {
					t.Fatal(err)
				}
				return acked == 1
			}
	case "reconcile":
		digest, err := contracts.Digest(a)
		if err != nil {
			t.Fatal(err)
		}
		request := contracts.ReconcileRequest{Receipt: receipt, Revision: 1, AssignmentDigest: digest}
		return c, func(ctx context.Context, changed bool) ([]byte, error) {
			r := request
			if changed {
				r.Revision++
			}
			return c.Reconcile(ctx, r)
		}, func() bool { return ingressCount(t, c, "execution_reports") == 1 }
	case "lost-spool":
		request := contracts.LostSpoolResolution{Receipt: receipt, SpoolIrrecoverablyLost: true, ExecutionTerminated: true, EvidenceKind: "operator_exact_execution_terminated", Reason: "synthetic exact termination evidence"}
		return c, func(ctx context.Context, changed bool) ([]byte, error) {
			r := request
			if changed {
				r.Reason += " changed"
			}
			return c.ResolveLostSpool(ctx, r)
		}, func() bool { return ingressCount(t, c, "terminal_evidence") == 1 }
	default:
		t.Fatal("unknown control operation", kind)
		return nil, nil, nil
	}
}

func TestControlOperationsReplayCommitAndCancellation(t *testing.T) {
	for _, kind := range []string{"control", "ack", "reconcile", "lost-spool"} {
		for _, committed := range []bool{false, true} {
			name := kind + "/before-commit"
			if committed {
				name = kind + "/lost-committed-reply"
			}
			t.Run(name, func(t *testing.T) {
				c, invoke, applied := controlOperationFixture(t, kind)
				before := ingressCount(t, c, "requests")
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				if _, err := invoke(ctx, false); !errors.Is(err, context.Canceled) || applied() || ingressCount(t, c, "requests") != before {
					t.Fatal("canceled control operation changed authority", err)
				}
				failure := errors.New("synthetic control commit boundary failure")
				c.testCommitBoundary = func(operation string, after bool) error {
					if operation == "request" && after == committed {
						return failure
					}
					return nil
				}
				if _, err := invoke(context.Background(), false); err != failure {
					t.Fatal("control operation hid commit failure", err)
				}
				c.testCommitBoundary = nil
				want := before
				if committed {
					want++
				}
				if applied() != committed || ingressCount(t, c, "requests") != want {
					t.Fatal("control effect and replay did not commit/roll back together")
				}
				original, err := invoke(context.Background(), false)
				if err != nil || !applied() || ingressCount(t, c, "requests") != before+1 {
					t.Fatal("original control retry failed", err)
				}
				replay, err := invoke(context.Background(), false)
				if err != nil || !bytes.Equal(original, replay) {
					t.Fatal("control replay changed exact bytes", err)
				}
				if _, err := invoke(context.Background(), true); err == nil || ingressCount(t, c, "requests") != before+1 {
					t.Fatal("changed control body accepted or changed history", err)
				}
				principal := "worker:local"
				if kind == "control" || kind == "lost-spool" {
					principal = "operator"
				}
				var outcome []byte
				if err := c.db.QueryRow("SELECT outcome FROM requests WHERE principal=? AND id=?", principal, kind).Scan(&outcome); err != nil || !bytes.Equal(outcome, original) {
					t.Fatal("control operation changed its original replay namespace", err)
				}
			})
		}
	}
}

func TestPollControlOperationReadOnlyBindingAndCancellation(t *testing.T) {
	c, _ := ingressFixture(t)
	a := ingressAssignment(t, c, "control-read")
	receipt := operationReceipt(a, "control-read")
	read := func() contracts.AssignmentControl {
		t.Helper()
		var before, after int64
		if err := c.db.QueryRow("SELECT total_changes()").Scan(&before); err != nil {
			t.Fatal(err)
		}
		body, err := c.PollControl(context.Background(), receipt)
		var result contracts.AssignmentControl
		if err != nil || contracts.Decode(bytes.NewReader(body), &result) != nil {
			t.Fatal("control read failed", err)
		}
		if err := c.db.QueryRow("SELECT total_changes()").Scan(&after); err != nil || before != after {
			t.Fatal("control read mutated authority", err)
		}
		return result
	}
	if result := read(); result.AssignmentID != a.AssignmentID || result.Revision != 0 || result.Action != "" {
		t.Fatal("uncontrolled assignment projection changed", result)
	}
	request := contracts.ControlRequest{SchemaVersion: 1, RequestID: "drain-read", TargetKind: "run", TargetID: a.RunID, Action: "drain", TerminateAt: a.TerminateAt}
	if _, err := c.RequestControl(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if result := read(); result.Action != "drain" || result.Revision != 1 || !result.TerminateAt.Equal(a.TerminateAt) {
		t.Fatal("original control not projected", result)
	}
	foreign := receipt
	foreign.SessionID = "foreign-session"
	if _, err := c.PollControl(context.Background(), foreign); err == nil {
		t.Fatal("foreign session read original assignment control")
	}
	if ingressCount(t, c, "requests") != 1 {
		t.Fatal("control reads persisted replay outcomes")
	}
	conn, err := c.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := c.PollControl(ctx, receipt); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("control read ignored original caller while waiting for SQL", err)
	}
}
