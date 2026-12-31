package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func TestWorkerBudgetOperationReadOnlyOriginalReservation(t *testing.T) {
	c, _ := ingressFixture(t)
	seedFixtureInventory(t, c)
	ctx := context.Background()
	if _, err := c.Submit(ctx, oneSubmission("budget-operation")); err != nil {
		t.Fatal(err)
	}
	body, err := c.Poll(ctx, contracts.PollRequest{SchemaVersion: 1, RequestID: "budget-poll", WorkerID: "local", SessionID: "fixture-inventory"})
	var work contracts.Work
	if err != nil || contracts.Decode(bytes.NewReader(body), &work) != nil || work.Assignment == nil {
		t.Fatal("budget assignment unavailable", err)
	}
	a := work.Assignment
	var before, after int64
	if err := c.db.QueryRow("SELECT total_changes()").Scan(&before); err != nil {
		t.Fatal(err)
	}
	budget, err := c.WorkerBudget(ctx, a.WorkerID, a.SessionID, a.AssignmentID)
	if err != nil || budget.PolicyRevision != a.PolicyRevision || budget.Approval.WorkerID != a.WorkerID {
		t.Fatal("original native budget unavailable", err)
	}
	if err := c.db.QueryRow("SELECT total_changes()").Scan(&after); err != nil || before != after {
		t.Fatal("budget read changed authority", err)
	}
	for _, identity := range [][3]string{{"foreign", a.SessionID, a.AssignmentID}, {a.WorkerID, "foreign", a.AssignmentID}, {a.WorkerID, a.SessionID, "foreign"}} {
		_, err := c.WorkerBudget(ctx, identity[0], identity[1], identity[2])
		var lookup *WorkerBudgetLookupError
		if !errors.As(err, &lookup) {
			t.Fatal("original binding failure lost lookup stage", err)
		}
	}
	if _, err := c.db.Exec("DELETE FROM allocation_reservations WHERE assignment_id=?", a.AssignmentID); err != nil {
		t.Fatal(err)
	}
	_, err = c.WorkerBudget(ctx, a.WorkerID, a.SessionID, a.AssignmentID)
	var lookup *WorkerBudgetLookupError
	if !errors.As(err, &lookup) || !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("reservation lookup lost stage or exact underlying cause", err)
	}
	if ingressCount(t, c, "requests") != 2 {
		t.Fatal("budget reads persisted request outcomes")
	}
}

func TestWorkerBudgetOperationAcquisitionCancellation(t *testing.T) {
	c, _ := ingressFixture(t)
	conn, err := c.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err = c.WorkerBudget(ctx, "local", "session", "assignment")
	var lookup *WorkerBudgetLookupError
	if !errors.Is(err, context.DeadlineExceeded) || errors.As(err, &lookup) {
		t.Fatal("transaction acquisition ignored cancellation or became a lookup failure", err)
	}
}
