package controller

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/platform"
)

// Real native registration, original controller attestation, producer child,
// validation, worker control and same-session reopen compose through normal APIs.
// No provider, study payload or production state is involved.
func ScenarioNativeControlOnlyCompositionDrainAndReopenPreservesAcceptedPrefix(t *testing.T, constructors HTTPConstructors) {
	f := setup(t, constructors)
	ctx := context.Background()
	submission := submission("native-control-only")
	if err := f.operator.Do(ctx, "POST", "/v1/runs", submission, nil); err != nil {
		t.Fatal(err)
	}
	cfg := agent.Config{Root: filepath.Join(t.TempDir(), "native-agent"), WorkerID: "local", SessionID: "stable-native-session", HostID: "local", Runtime: f.cfg.Runtime, Profile: f.cfg.Profile, RuntimeArgv: []string{f.app, "--delay-millis", "500"}, Client: f.worker, MaxArtifactBytes: 1 << 20, MaxConcurrent: 1}
	start := func() (context.CancelFunc, <-chan error) {
		t.Helper()
		runCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- agent.Run(runCtx, cfg) }()
		return cancel, done
	}
	cancel, done := start()
	joined := false
	defer func() {
		cancel()
		if !joined {
			<-done
		}
	}()
	var originalID string
	await(t, func() bool {
		status, err := f.c.Status(ctx, submission.RunID)
		if err != nil || status.Accepted < 1 {
			return false
		}
		if err := f.c.db.QueryRow("SELECT id FROM assignments WHERE run_id=? ORDER BY rowid LIMIT 1", submission.RunID).Scan(&originalID); err != nil {
			return false
		}
		return true
	})
	journalPath := filepath.Join(cfg.Root, "active", contracts.Hash([]byte(originalID)), "journal.json")
	var originalJournal struct {
		Work           contracts.Work `json:"work"`
		Started        []string       `json:"started"`
		NativeDigest   string         `json:"native_clock_assignment_digest"`
		ProcessStarted bool           `json:"process_started"`
	}
	await(t, func() bool {
		body, err := os.ReadFile(journalPath)
		return err == nil && json.Unmarshal(body, &originalJournal) == nil && len(originalJournal.Started) == 2
	})
	original := *originalJournal.Work.Assignment
	digest, _ := contracts.Digest(original)
	if !original.ExecutionClocksOmitted() || originalJournal.NativeDigest != digest || !originalJournal.ProcessStarted {
		t.Fatal("native child started without exact attested omission", originalJournal)
	}
	var wire map[string]json.RawMessage
	body, err := json.Marshal(original)
	if err != nil || json.Unmarshal(body, &wire) != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"stop_new_units_at", "terminate_at", "handoff_deadline"} {
		if _, exists := wire[field]; exists {
			t.Fatal("native default manufactured execution clock", field)
		}
	}
	var control contracts.ControlStatus
	request := contracts.ControlRequest{SchemaVersion: 1, RequestID: "native-explicit-drain", TargetKind: "worker", TargetID: cfg.WorkerID, ExpectedRevision: 0, Action: "drain", TerminateAt: time.Now().UTC().Add(100 * time.Millisecond)}
	if err := f.operator.Do(ctx, "POST", "/v1/control", request, &control); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool {
		if err := f.operator.Do(ctx, "GET", "/v1/control/status?kind=worker&target=local", nil, &control); err != nil {
			return false
		}
		return control.LiveAssignments == 0 && control.PendingBarriers == 0 && control.UncertainAssignments == 0 && control.IssuancePaused
	})
	cancel()
	runErr := <-done
	joined = true
	if runErr != nil && !platform.IsPureCancellation(runErr) {
		t.Fatal("controlled native shutdown", runErr)
	}
	inspection := agent.CheckLocalQuiescence(cfg.Root)
	if inspection.State != "quiescent" || inspection.PendingDelivery != 0 {
		t.Fatal("native drain did not retain complete quiescent handback", inspection)
	}
	status, err := f.c.UnitStatus(ctx, submission.RunID, "b")
	if err != nil || len(status.Owners) != 0 {
		t.Fatal("interrupted unit retained original owner", status, err)
	}
	if status.OperationalReason != "" {
		repair := contracts.UnitRepairRequest{SchemaVersion: 1, RequestID: "native-explicit-interruption-policy", RunID: status.RunID, UnitID: status.UnitID, SpecDigest: status.SpecDigest, ExpectedInspectionToken: status.InspectionToken, GrantAttempts: 0, Reason: "Allow unchanged synthetic interrupted work within its existing retry allowance"}
		if err := f.operator.Do(ctx, "POST", "/v1/unit-repair", repair, &status); err != nil {
			t.Fatal(err)
		}
	}
	request = contracts.ControlRequest{SchemaVersion: 1, RequestID: "native-explicit-resume", TargetKind: "worker", TargetID: cfg.WorkerID, ExpectedRevision: control.Revision, Action: "resume"}
	if err := f.operator.Do(ctx, "POST", "/v1/control", request, &control); err != nil {
		t.Fatal(err)
	}
	// The same root/session reopens. Accepted a must not be part of new work.
	cancel, done = start()
	joined = false
	await(t, func() bool {
		status, err := f.c.Status(ctx, submission.RunID)
		return err == nil && status.Accepted == len(submission.Units) && status.Quiescent
	})
	cancel()
	runErr = <-done
	joined = true
	if runErr != nil && !errors.Is(runErr, context.Canceled) && !platform.IsPureCancellation(runErr) {
		t.Fatal("same-session reopen", runErr)
	}
	var acceptedCandidates, acceptedAttempts, loss int
	if err := f.c.db.QueryRow("SELECT count(*) FROM candidates WHERE run_id=? AND unit_id='a'", submission.RunID).Scan(&acceptedCandidates); err != nil {
		t.Fatal(err)
	}
	if err := f.c.db.QueryRow("SELECT attempts FROM unit_attempts WHERE run_id=? AND unit_id='a'", submission.RunID).Scan(&acceptedAttempts); err != nil {
		t.Fatal(err)
	}
	if err := f.c.db.QueryRow("SELECT sum(data_loss) FROM unit_attempts WHERE run_id=?", submission.RunID).Scan(&loss); err != nil {
		t.Fatal(err)
	}
	if acceptedCandidates != 1 || acceptedAttempts != 1 || loss != 0 {
		t.Fatal("native reopen replayed accepted prefix or fabricated loss", acceptedCandidates, acceptedAttempts, loss)
	}
	var originalBody []byte
	if err := f.c.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", originalID).Scan(&originalBody); err != nil {
		t.Fatal(err)
	}
	if contracts.Hash(originalBody) != contracts.Hash(body) {
		t.Fatal("original omitted manifest changed on drain/reopen")
	}
}
