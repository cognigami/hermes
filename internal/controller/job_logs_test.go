package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"hermes/internal/contracts"
)

type jobLogCapture struct {
	mu   sync.Mutex
	data bytes.Buffer
}

func (b *jobLogCapture) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.data.Write(p)
}
func (b *jobLogCapture) events(t *testing.T) []jobLog {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var events []jobLog
	for _, line := range strings.Split(strings.TrimSpace(b.data.String()), "\n") {
		if line == "" {
			continue
		}
		var e jobLog
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			t.Fatal(err, line)
		}
		events = append(events, e)
	}
	return events
}
func captureJobLogs(t *testing.T) *jobLogCapture {
	t.Helper()
	b := &jobLogCapture{}
	output, flags, prefix := log.Writer(), log.Flags(), log.Prefix()
	log.SetOutput(b)
	log.SetFlags(0)
	log.SetPrefix("")
	t.Cleanup(func() { log.SetOutput(output); log.SetFlags(flags); log.SetPrefix(prefix) })
	return b
}

func ScenarioJobLogsAuthenticatedOriginalBindingAndNoAuthorityMutation(t *testing.T, constructors HTTPConstructors) {
	c, _ := ingressFixture(t)
	a := ingressAssignment(t, c, "logged-job")
	wire := fcpWire(t, constructors.Plain(c))
	logs := captureJobLogs(t)
	batch := contracts.JobLogBatch{SchemaVersion: 1, AssignmentID: a.AssignmentID, WorkerID: a.WorkerID, SessionID: a.SessionID,
		Entries: []contracts.JobLogEntry{{Time: time.Now().UTC(), Data: "progress 50%\nforged infrastructure line\r\x1b[31m"}}, Dropped: 5}
	requests := ingressCount(t, c, "requests")
	var ack contracts.Acknowledgment
	if err := wire.generatedWorker.Do(context.Background(), http.MethodPost, "/v1/job-logs", batch, &ack); err != nil || !ack.Received {
		t.Fatal(ack, err)
	}
	events := logs.events(t)
	if len(events) != 2 || events[0].Event != "job_log" || events[0].RunID != a.RunID || events[0].AssignmentID != a.AssignmentID || events[0].Data != batch.Entries[0].Data || events[0].ReceivedAt.IsZero() || events[0].Time == nil || !events[0].Time.Equal(batch.Entries[0].Time) || events[1].Dropped != 5 {
		t.Fatal(events)
	}
	if ingressCount(t, c, "requests") != requests || ingressCount(t, c, "candidates") != 0 || ingressCount(t, c, "acceptances") != 0 {
		t.Fatal("logs changed durable execution/result authority")
	}
	// A final arriving first does not race away the original log binding.
	if _, err := c.db.Exec("UPDATE assignments SET final='{}' WHERE id=?", a.AssignmentID); err != nil {
		t.Fatal(err)
	}
	if err := wire.generatedWorker.Do(context.Background(), http.MethodPost, "/v1/job-logs", batch, &ack); err != nil {
		t.Fatal("late exact batch refused", err)
	}
}

func ScenarioJobLogsRejectForeignAndMalformedBatches(t *testing.T, constructors HTTPConstructors) {
	c, _ := ingressFixture(t)
	a := ingressAssignment(t, c, "logs-guards")
	wire := fcpWire(t, constructors.Plain(c))
	logs := captureJobLogs(t)
	batch := contracts.JobLogBatch{SchemaVersion: 1, AssignmentID: a.AssignmentID, WorkerID: a.WorkerID, SessionID: a.SessionID, Entries: []contracts.JobLogEntry{{Time: time.Now().UTC(), Data: "private text"}}}
	var ack contracts.Acknowledgment
	if err := wire.operator.Do(context.Background(), http.MethodPost, "/v1/job-logs", batch, &ack); err == nil {
		t.Fatal("operator impersonated worker")
	}
	for _, mutate := range []func(*contracts.JobLogBatch){
		func(b *contracts.JobLogBatch) { b.WorkerID = "other" },
		func(b *contracts.JobLogBatch) { b.SessionID = "other" },
		func(b *contracts.JobLogBatch) { b.AssignmentID = "other" },
		func(b *contracts.JobLogBatch) { b.Dropped = -1 },
		func(b *contracts.JobLogBatch) { b.Entries = nil },
		func(b *contracts.JobLogBatch) { b.SchemaVersion = 2 },
		func(b *contracts.JobLogBatch) {
			b.Entries = []contracts.JobLogEntry{{Time: time.Now(), Data: strings.Repeat("x", contracts.MaxJobLogTextBytes+1)}}
		},
	} {
		bad := batch
		mutate(&bad)
		if err := wire.generatedWorker.Do(context.Background(), http.MethodPost, "/v1/job-logs", bad, &ack); err == nil {
			t.Fatal("invalid batch accepted")
		}
	}
	response, err := wire.generatedWorker.HTTP.Get(wire.generatedWorker.URL + "/v1/job-logs")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusMethodNotAllowed || len(logs.events(t)) != 0 {
		t.Fatal("invalid request emitted customer text")
	}
}
