package controller

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func TestRecordJobLogsOperationOriginalBindingAndNoMutation(t *testing.T) {
	c, _ := ingressFixture(t)
	a := ingressAssignment(t, c, "log-operation")
	logs := captureJobLogs(t)
	batch := contracts.JobLogBatch{SchemaVersion: 1, WorkerID: a.WorkerID, SessionID: a.SessionID, AssignmentID: a.AssignmentID, Entries: []contracts.JobLogEntry{{Time: time.Now().UTC(), Data: "synthetic progress"}}, Dropped: 7}
	var before, after int64
	if err := c.db.QueryRow("SELECT total_changes()").Scan(&before); err != nil {
		t.Fatal(err)
	}
	if err := c.RecordJobLogs(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	if err := c.db.QueryRow("SELECT total_changes()").Scan(&after); err != nil || before != after || ingressCount(t, c, "requests") != 0 {
		t.Fatal("observation mutated durable authority/replay", err)
	}
	events := logs.events(t)
	if len(events) != 2 || events[0].AssignmentID != a.AssignmentID || events[0].RunID != a.RunID || events[0].Data != batch.Entries[0].Data || events[1].Dropped != batch.Dropped {
		t.Fatal("original observation projection changed", events)
	}
	if _, err := c.db.Exec("UPDATE assignments SET final='{}' WHERE id=?", a.AssignmentID); err != nil {
		t.Fatal(err)
	}
	if err := c.RecordJobLogs(context.Background(), batch); err != nil || len(logs.events(t)) != 4 {
		t.Fatal("late/repeated original observation was not emitted", err)
	}
	for _, field := range []string{"worker", "session", "assignment", "invalid"} {
		bad := batch
		switch field {
		case "worker":
			bad.WorkerID = "foreign"
		case "session":
			bad.SessionID = "foreign"
		case "assignment":
			bad.AssignmentID = "missing"
		case "invalid":
			bad.Dropped = -1
		}
		err := c.RecordJobLogs(context.Background(), bad)
		var binding *JobLogBindingError
		if err == nil || (field != "invalid" && !errors.As(err, &binding)) || len(logs.events(t)) != 4 {
			t.Fatal("invalid/foreign observation emitted content or lost binding stage", field, err)
		}
		if field == "assignment" && !errors.Is(err, sql.ErrNoRows) {
			t.Fatal("binding stage lost original lookup cause", err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := c.RecordJobLogs(ctx, batch)
	var binding *JobLogBindingError
	if !errors.Is(err, context.Canceled) || errors.As(err, &binding) || len(logs.events(t)) != 4 {
		t.Fatal("acquisition cancellation became a binding failure or emitted observations", err)
	}
}
