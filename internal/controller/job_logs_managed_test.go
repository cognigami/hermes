package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func jobLogData(events []jobLog) []string {
	var data []string
	for _, event := range events {
		if event.Event == "job_log" {
			data = append(data, event.Data)
		}
	}
	return data
}
func jobLogHasReason(events []jobLog, reason string) bool {
	for _, event := range events {
		if event.Reason == reason {
			return true
		}
	}
	return false
}

func TestManagedJobLogsSuppressUnchangedPrefixPreserveMultiplicityAndReset(t *testing.T) {
	f, owner, _ := drGraph(t)
	logs := captureJobLogs(t)
	var body atomic.Value
	body.Store(`[{"data":"same","stream_name":"stderr","time":1},{"data":"same","stream_name":"stderr","time":1}]`)
	var calls atomic.Int64
	provider := managedLogsProvider(t, owner, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/kernels.KernelsApiService/GetKernelSessionLogsStream" {
			t.Error("unexpected provider effect")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body.Load().(string)))
	}))
	before, err := f.c.ManagedSession(context.Background(), owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	source := func(ctx context.Context, got ManagedSession) (*kaggle.CPUHTTP, error) {
		if got.Execution == nil || *got.Execution != *owner.Execution || ingressCount(t, f.c, "ingress_transfers") != 1 {
			t.Error("lost exact identity/transfer hold")
		}
		return provider, nil
	}
	cache := &managedJobLogCache{}
	f.c.managedJobLogPass(context.Background(), source, cache)
	f.c.managedJobLogPass(context.Background(), source, cache)
	if data := jobLogData(logs.events(t)); len(data) != 2 || data[0] != "same" || data[1] != "same" {
		t.Fatal("replayed history or collapsed multiplicity", data)
	}
	body.Store(`[{"data":"same","stream_name":"stderr","time":1},{"data":"same","stream_name":"stderr","time":1},{"data":"new","stream_name":"stdout","time":2}]`)
	f.c.managedJobLogPass(context.Background(), source, cache)
	if data := jobLogData(logs.events(t)); len(data) != 3 || data[2] != "new" {
		t.Fatal(data)
	}
	body.Store(`[{"data":"rotated","stream_name":"stderr","time":3}]`)
	f.c.managedJobLogPass(context.Background(), source, cache)
	if data := jobLogData(logs.events(t)); len(data) != 4 || data[3] != "rotated" || !jobLogHasReason(logs.events(t), "history_reset_replay") {
		t.Fatal(data)
	}
	after, err := f.c.ManagedSession(context.Background(), owner.ID)
	if err != nil || string(encoded(before)) != string(encoded(after)) || ingressCount(t, f.c, "ingress_transfers") != 0 || calls.Load() != 4 {
		t.Fatal("observations changed authority/held transfer", err)
	}
	if ingressCount(t, f.c, "candidates") != 0 || ingressCount(t, f.c, "acceptances") != 0 {
		t.Fatal("logs accepted science")
	}
}

func TestManagedJobLogsBoundedSnapshotFailureAndFinalTail(t *testing.T) {
	f, owner, _ := drGraph(t)
	logs := captureJobLogs(t)
	var failed atomic.Bool
	failed.Store(true)
	var calls atomic.Int64
	provider := managedLogsProvider(t, owner, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if failed.Load() {
			http.Error(w, "PRIVATE-CAPABILITY-SENTINEL", http.StatusTooManyRequests)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		entries := make([]kaggle.CPULogEntry, jobLogSnapshotEntries+1)
		for i := range entries {
			entries[i] = kaggle.CPULogEntry{Data: "progress", StreamName: "stderr", Time: json.RawMessage(`1`)}
		}
		_ = json.NewEncoder(w).Encode(entries)
	}))
	source := func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { return provider, nil }
	cache := &managedJobLogCache{}
	f.c.managedJobLogPass(context.Background(), source, cache)
	if !jobLogHasReason(logs.events(t), "provider_error") || len(jobLogData(logs.events(t))) != 0 {
		t.Fatal("failure not observable")
	}
	for _, e := range logs.events(t) {
		if strings.Contains(e.Data+e.Reason, "PRIVATE-CAPABILITY") {
			t.Fatal("private failure exposed")
		}
	}
	failed.Store(false)
	// A closed owner receives one final bounded observation; it is not proof of
	// complete logs. Exact terminal/phase authority remains the existing fixture.
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	owner.Phase = ManagedClosed
	if err = managedSave(tx, owner); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	f.c.managedJobLogPass(context.Background(), source, cache)
	f.c.managedJobLogPass(context.Background(), source, cache)
	if calls.Load() != 2 || !jobLogHasReason(logs.events(t), "byte_limit") || len(jobLogData(logs.events(t))) == 0 || len(jobLogData(logs.events(t))) > jobLogSnapshotEntries || ingressCount(t, f.c, "ingress_transfers") != 0 {
		t.Fatal("unbounded/repeated final read", calls.Load())
	}
}

func TestManagedJobLogsImmediateCadenceCancellationAndDisable(t *testing.T) {
	f, owner, _ := drGraph(t)
	captureJobLogs(t)
	entered := make(chan struct{}, 1)
	unblock := make(chan struct{})
	provider := managedLogsProvider(t, owner, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(": waiting for logs\n\n"))
		w.(http.Flusher).Flush()
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-unblock:
		}
	}))
	// Unblock the synthetic handler even if an assertion fails, before server cleanup.
	t.Cleanup(func() { close(unblock) })
	source := func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { return provider, nil }
	if err := f.c.RunManagedJobLogs(context.Background(), source, 0); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
		t.Fatal("disabled loop called provider")
	default:
	}
	if err := f.c.RunManagedJobLogs(context.Background(), source, -time.Second); err == nil {
		t.Fatal("negative interval accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- f.c.RunManagedJobLogs(ctx, source, time.Hour) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("first observation not immediate")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("logging did not join cancellation")
	}
	if ingressCount(t, f.c, "ingress_transfers") != 0 {
		t.Fatal("canceled logger retained transfer")
	}
}

func TestManagedJobLogsWaitConfiguredIntervalBetweenPasses(t *testing.T) {
	f, _, _ := drGraph(t)
	captureJobLogs(t)
	observed := make(chan time.Time, 2)
	source := func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) {
		observed <- time.Now()
		return nil, ErrManagedUnavailable
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	interval := 20 * time.Millisecond
	go func() { done <- f.c.RunManagedJobLogs(ctx, source, interval) }()
	var times [2]time.Time
	for i := range times {
		select {
		case times[i] = <-observed:
		case <-time.After(3 * time.Second):
			t.Fatal("configured observation did not recur")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("observer did not join")
	}
	if times[1].Sub(times[0]) < interval {
		t.Fatal("observer retried before configured interval")
	}
}

func TestManagedJobLogsFiniteFramesSurviveProviderAndControllerEncoding(t *testing.T) {
	for _, tc := range []struct{ name, data string }{
		{"ascii", strings.Repeat("x", contracts.MaxJobLogTextBytes)},
		{"control", strings.Repeat("\x00", contracts.MaxJobLogTextBytes)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := tc.data
			f, owner, env := drGraph(t)
			logs := captureJobLogs(t)
			a := env.Bundle.Members[0].Work.Assignment
			var providerEntries []kaggle.CPULogEntry
			for i := 0; i < contracts.MaxJobLogEntries; i++ {
				// Same one-entry envelope emitted by the finite stderr sink; its
				// direct writer regression separately checks the real emitted bytes.
				batch := contracts.JobLogBatch{SchemaVersion: 1, AssignmentID: a.AssignmentID, WorkerID: a.WorkerID, SessionID: a.SessionID,
					Entries: []contracts.JobLogEntry{{Time: time.Now().UTC(), Data: data}}}
				line, err := json.Marshal(batch)
				if err != nil {
					t.Fatal(err)
				}
				providerEntries = append(providerEntries, kaggle.CPULogEntry{Data: string(line) + "\n", StreamName: "stderr", Time: json.RawMessage(`1`)})
			}
			provider := managedLogsProvider(t, owner, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(providerEntries)
			}))
			f.c.managedJobLogPass(context.Background(), func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) { return provider, nil }, &managedJobLogCache{})
			observed := jobLogData(logs.events(t))
			if len(observed) != contracts.MaxJobLogEntries || jobLogHasReason(logs.events(t), "byte_limit") || jobLogHasReason(logs.events(t), "provider_error") {
				t.Fatal("valid finite frames could not traverse provider/controller bounds", len(observed))
			}
			for _, line := range observed {
				var batch contracts.JobLogBatch
				if err := contracts.Decode(strings.NewReader(line), &batch); err != nil || batch.Validate() != nil || batch.AssignmentID != a.AssignmentID || len(batch.Entries) != 1 || batch.Entries[0].Data != data {
					t.Fatal("finite attribution/text changed", err)
				}
			}
			for _, event := range logs.events(t) {
				body, err := json.Marshal(event)
				if err != nil || len(body)+1 > MaxManagedLogRecordBytes {
					t.Fatal("encoded controller event exceeded bound", err)
				}
			}
		})
	}
}

func TestManagedJobLogsHintOnlyNoProviderAndCacheBound(t *testing.T) {
	f, owner, _ := drGraph(t)
	logs := captureJobLogs(t)
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	owner.CandidateExecution, owner.Execution = owner.Execution, nil
	if err = managedSave(tx, owner); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	f.c.managedJobLogPass(context.Background(), func(context.Context, ManagedSession) (*kaggle.CPUHTTP, error) {
		t.Error("hint reached provider")
		return nil, ErrManagedUnavailable
	}, &managedJobLogCache{})
	cache := &managedJobLogCache{}
	for i := 0; i < jobLogOwnerCache+1; i++ {
		cache.put(string(rune(i+1)), managedJobLogState{})
	}
	if len(cache.states) != jobLogOwnerCache || len(cache.order) != jobLogOwnerCache || !jobLogHasReason(logs.events(t), "owner_cache_evicted") {
		t.Fatal("unbounded owner cache")
	}
}
