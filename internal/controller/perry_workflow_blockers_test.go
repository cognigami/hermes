package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
)

// These are localized metadata fixtures, not claims that application execution
// or scientific validation happened in the status tests.
func pwbExec(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.Exec(query, args...); err != nil {
		t.Fatal(err)
	}
}

func pwbRegister(t *testing.T, f *workflowFixture, name string) contracts.WorkflowRegistration {
	t.Helper()
	r := f.registration
	r.RequestID, r.WorkflowID = name+"-register", name
	r.Initial = workflowGraph(name + "-run")
	u := r.Initial.Units[0]
	u.UnitID, u.SpecDigest = name+"-independent", contracts.Hash([]byte(name+"-independent"))
	r.Initial.Units = append(r.Initial.Units, u)
	r.Initial.Packages = append(r.Initial.Packages, contracts.Package{SchemaVersion: 1, PackageID: name + "-independent", Units: []contracts.UnitRef{{UnitID: u.UnitID, SpecDigest: u.SpecDigest}}})
	r.DecisionUnit = r.Initial.Units[0].UnitID
	registered, err := f.c.RegisterWorkflow(context.Background(), r, f.adapter)
	if err != nil || registered.Reason != "" {
		t.Fatal("registration cached a transient waiting reason", registered, err)
	}
	return r
}

func pwbAssignment(t *testing.T, f *workflowFixture, r contracts.WorkflowRegistration, suffix string) contracts.Assignment {
	t.Helper()
	u := r.Initial.Units[0]
	a := contracts.Assignment{SchemaVersion: 1, AssignmentID: r.WorkflowID + "-" + suffix, RunID: r.Initial.RunID, WorkerID: "worker", SessionID: "metadata-fixture", PackageDigest: contracts.Hash([]byte(suffix)), Runtime: f.cfg.Runtime, Profile: f.cfg.Profile, PolicyRevision: f.cfg.ResourcePolicy.Revision, Allocation: f.cfg.ResourcePolicy.Profiles[0].Allocation, Units: []contracts.UnitRef{{UnitID: u.UnitID, SpecDigest: u.SpecDigest}}, StopNewUnitsAt: time.Now().Add(time.Minute), TerminateAt: time.Now().Add(2 * time.Minute), HandoffDeadline: time.Now().Add(3 * time.Minute)}
	if _, err := f.c.db.Exec("INSERT INTO assignments(id,run_id,worker,session,manifest) VALUES(?,?,?,?,?)", a.AssignmentID, a.RunID, a.WorkerID, a.SessionID, encoded(a)); err != nil {
		t.Fatal(err)
	}
	// Original membership is the issuance identity, even for metadata-only
	// resource/backoff fixtures; an aggregate attempt count is not its identity.
	if _, err := f.c.db.Exec("INSERT INTO members VALUES(?,?,?)", a.AssignmentID, a.RunID, u.UnitID); err != nil {
		t.Fatal(err)
	}
	return a
}

func pwbCandidate(t *testing.T, f *workflowFixture, r contracts.WorkflowRegistration, unit contracts.Unit, suffix, state string) string {
	t.Helper()
	bound := r
	bound.Initial.Units = []contracts.Unit{unit}
	a := pwbAssignment(t, f, bound, suffix)
	v := contracts.Candidate{SchemaVersion: 1, UnitID: unit.UnitID, SpecDigest: unit.SpecDigest, AssignmentID: a.AssignmentID, AttemptID: a.AssignmentID, Outcome: "complete", Files: []contracts.ResultFile{{Path: "decision.json", Artifact: f.decision}}}
	digest, err := contracts.Digest(v)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.c.db.Exec("INSERT INTO candidates(digest,run_id,unit_id,assignment_id,manifest,output_digest,state) VALUES(?,?,?,?,?,?,?)", digest, r.Initial.RunID, unit.UnitID, a.AssignmentID, encoded(v), contracts.Hash([]byte(suffix)), state); err != nil {
		t.Fatal(err)
	}
	return digest
}

func pwbSnapshot(t *testing.T, c *Controller, id string) []byte {
	t.Helper()
	var state, reason string
	var revision, stage, submitted, attempts int64
	if err := c.db.QueryRow("SELECT revision,state,current_stage,submitted_units,reason,adapter_attempts FROM workflows WHERE id=?", id).Scan(&revision, &state, &stage, &submitted, &reason, &attempts); err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, table := range []string{"workflows", "workflow_stages", "workflow_intents", "runs", "owners", "assignments", "unit_attempts", "candidates", "acceptances", "target_controls", "assignment_controls", "validator_claims"} {
		counts[table] = ingressCount(t, c, table)
	}
	var unitAttempts, validationAttempts int64
	if err := c.db.QueryRow("SELECT coalesce(sum(attempts),0) FROM unit_attempts").Scan(&unitAttempts); err != nil {
		t.Fatal(err)
	}
	if err := c.db.QueryRow("SELECT coalesce(sum(attempts),0) FROM candidates").Scan(&validationAttempts); err != nil {
		t.Fatal(err)
	}
	return encoded([]any{revision, state, stage, submitted, reason, attempts, counts, unitAttempts, validationAttempts})
}

func pwbRaw(t *testing.T, c *Controller, id string) contracts.WorkflowStatus {
	t.Helper()
	tx, err := c.db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	s, err := workflowStatus(tx, id)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestPerryWorkflowBlockersLocalizedMetadataAndIndependentReadiness(t *testing.T) {
	f := newWorkflowFixture(t, nil)
	for _, tc := range []struct{ name, want string }{
		{"placement", "waiting approved placement/admission"},
		{"live", "owner owned"},
		{"uncertain", "owner uncertain"},
		{"pending", "retained validation"},
		{"exhausted", "attempt budget exhausted"},
		{"rejected", "domain rejection"},
		{"backoff", "resource retry backoff"},
		{"resource-fit", "no approved resource profile fits"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := pwbRegister(t, f, "block-"+tc.name)
			u := r.Initial.Units[0]
			switch tc.name {
			case "live", "uncertain":
				a := pwbAssignment(t, f, r, "owner")
				pwbExec(t, f.c.db, "INSERT INTO owners VALUES(?,?,?)", r.Initial.RunID, u.UnitID, a.AssignmentID)
				if tc.name == "uncertain" {
					pwbExec(t, f.c.db, "INSERT INTO execution_reports VALUES(?,'uncertain',?)", a.AssignmentID, []byte("{}"))
				}
			case "pending", "rejected":
				state := "pending"
				if tc.name == "rejected" {
					state = "rejected"
				}
				pwbCandidate(t, f, r, u, "candidate", state)
			case "exhausted":
				pwbExec(t, f.c.db, "INSERT INTO unit_attempts VALUES(?,?,?,'attempt budget exhausted',0)", r.Initial.RunID, u.UnitID, f.c.cfg.MaxAttempts)
			case "backoff":
				a := pwbAssignment(t, f, r, "resource")
				pwbExec(t, f.c.db, "UPDATE assignments SET final=? WHERE id=?", []byte("{}"), a.AssignmentID)
				pwbExec(t, f.c.db, "INSERT INTO unit_attempts VALUES(?,?,1,'',0)", r.Initial.RunID, u.UnitID)
				pwbExec(t, f.c.db, "INSERT INTO resource_failures VALUES(?,?,?,?,0,0,0,0,0,?,?)", r.Initial.RunID, u.UnitID, a.AssignmentID, 1, time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano), []byte("{}"))
			case "resource-fit":
				requirement := contracts.UnitResourceRequirement{UnitID: u.UnitID, Minimum: contracts.ResourceVector{MemoryBytes: 1 << 50}}
				pwbExec(t, f.c.db, "INSERT INTO resource_requirements VALUES(?,?,?)", r.Initial.RunID, u.UnitID, encoded(requirement))
			}
			before := pwbSnapshot(t, f.c, r.WorkflowID)
			var opens atomic.Int64
			f.c.store.TestObserveOpen = func(string) { opens.Add(1) }
			// Positive control: the observer sees a real canonical open before the
			// metadata-only measurement. It is not an unused counter.
			file, err := f.c.store.Open(f.registration.Settings.Digest)
			if err != nil {
				t.Fatal(err)
			}
			if err = file.Close(); err != nil || opens.Load() != 1 {
				t.Fatal("payload-open observer control failed", err)
			}
			opens.Store(0)
			for i := 0; i < 2; i++ {
				s, err := f.c.WorkflowStatus(context.Background(), r.WorkflowID)
				// Placement is shared by both units, so either is a truthful
				// representative. Specialized blockers must identify their unit.
				representative := strings.Contains(s.Reason, u.UnitID) || tc.name == "placement" && strings.Contains(s.Reason, r.Initial.Units[1].UnitID)
				if err != nil || s.State != "active" || s.Revision != 1 || !strings.Contains(s.Reason, "awaiting 2 current-stage unit acceptances") || !strings.Contains(s.Reason, tc.want) || !representative || !strings.Contains(s.Reason, "attempts ") {
					t.Fatal("localized waiting reason missing or changed workflow authority", s, err)
				}
			}
			if opens.Load() != 0 || pwbRaw(t, f.c, r.WorkflowID).Reason != "" || !bytes.Equal(before, pwbSnapshot(t, f.c, r.WorkflowID)) {
				t.Fatal("status opened payloads or mutated persistent workflow/execution metadata")
			}
			tx, err := f.c.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			ready, err := f.c.resourceReady(tx, r.Initial.RunID, r.Initial.Units[1].UnitID)
			var indexedReady int
			if err == nil {
				err = tx.QueryRow("SELECT ready FROM run_units WHERE run_id=? AND unit_id=?", r.Initial.RunID, r.Initial.Units[1].UnitID).Scan(&indexedReady)
			}
			tx.Rollback()
			if err != nil || !ready || indexedReady != 1 {
				t.Fatal("a localized blocker froze independent work", err)
			}
		})
	}
	f.c.store.TestObserveOpen = nil
}

func TestPerryWorkflowBlockersCanonicalAcceptanceClearsOldFailures(t *testing.T) {
	f := newWorkflowFixture(t, nil)
	r := pwbRegister(t, f, "accepted-blockers")
	u := r.Initial.Units[0]
	pwbExec(t, f.c.db, "INSERT INTO unit_attempts VALUES(?,?,?,'attempt budget exhausted',0)", r.Initial.RunID, u.UnitID, f.c.cfg.MaxAttempts)
	pwbCandidate(t, f, r, u, "rejected", "rejected")
	before, err := f.c.WorkflowStatus(context.Background(), r.WorkflowID)
	if err != nil || !strings.Contains(before.Reason, "attempt budget exhausted") || !strings.Contains(before.Reason, "domain rejection") {
		t.Fatal("negative canonical-acceptance control missing", err)
	}
	for i, unit := range r.Initial.Units {
		digest := pwbCandidate(t, f, r, unit, "canonical-"+unit.UnitID, "valid")
		pwbExec(t, f.c.db, "INSERT INTO acceptances VALUES(?,?,?,?,?)", r.Initial.RunID, unit.UnitID, digest, f.cfg.Validator, encoded(contracts.Verdict{SchemaVersion: 1, Valid: true}))
		if i == 0 {
			s, err := f.c.WorkflowStatus(context.Background(), r.WorkflowID)
			if err != nil || !strings.Contains(s.Reason, "awaiting 1 current-stage unit acceptances") || strings.Contains(s.Reason, "attempt budget exhausted") || strings.Contains(s.Reason, "domain rejection") {
				t.Fatal("canonical acceptance retained obsolete failure blockers", s, err)
			}
		}
	}
	status, err := f.c.Status(context.Background(), r.Initial.RunID)
	if err != nil || status.Accepted != 2 || status.Conflicts == 0 {
		t.Fatal("fixture did not retain canonical acceptance beside conflicting output", status, err)
	}
	beforeMetadata := pwbSnapshot(t, f.c, r.WorkflowID)
	s, err := f.c.WorkflowStatus(context.Background(), r.WorkflowID)
	if err != nil || s.State != "active" || s.Reason != "" || !bytes.Equal(beforeMetadata, pwbSnapshot(t, f.c, r.WorkflowID)) {
		t.Fatal("conflict invalidated acceptance or status invoked continuation", s, err)
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	f.c, err = Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	var opens atomic.Int64
	f.c.store.TestObserveOpen = func(string) { opens.Add(1) }
	s, err = f.c.WorkflowStatus(context.Background(), r.WorkflowID)
	if err != nil || s.State != "active" || s.Reason != "" || opens.Load() != 0 {
		t.Fatal("reopened accepted workflow read historical payloads or invented a stop", s, err)
	}
}

func TestPerryWorkflowBlockersReopenUsesCurrentStageOnly(t *testing.T) {
	f := newWorkflowFixture(t, nil)
	// Use the existing canonical-decision/intent/successor path for setup. The
	// old accepted assignment may still be owned; status must inspect only the
	// newly submitted current graph and never open the old decision/settings.
	workflowAccept(t, f, "first", f.decision)
	x := workflowLoad(t, f.c)
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err = persistWorkflowIntent(tx, x, contracts.WorkflowAdapterOutput{SchemaVersion: 1, Next: &f.next}); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = f.c.createWorkflowSuccessor(context.Background(), workflowLoad(t, f.c)); err != nil {
		t.Fatal(err)
	}
	pwbExec(t, f.c.db, "INSERT INTO unit_attempts VALUES(?,?,?,'HISTORICAL-ONLY-BLOCKER',0)", "first", f.registration.DecisionUnit, f.c.cfg.MaxAttempts)
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	var opens atomic.Int64
	f.cfg.testArtifactOpen = func(string) { opens.Add(1) }
	f.c, err = Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	before := pwbSnapshot(t, f.c, f.registration.WorkflowID)
	for i := 0; i < 2; i++ {
		s, err := f.c.WorkflowStatus(context.Background(), f.registration.WorkflowID)
		if err != nil || s.Stage != 1 || s.RunID != f.next.Submission.RunID || !strings.Contains(s.Reason, "awaiting 1 current-stage unit acceptances") || strings.Contains(s.Reason, "HISTORICAL-ONLY-BLOCKER") {
			t.Fatal("reopened status inspected historical work or lost current blocker", s, err)
		}
	}
	if opens.Load() != 0 || !bytes.Equal(before, pwbSnapshot(t, f.c, f.registration.WorkflowID)) {
		t.Fatal("recovery/status opened historical payloads or advanced workflow metadata", opens.Load())
	}
}

func ScenarioPerryWorkflowBlockersPreserveRecordedReasonsAndApproval(t *testing.T, constructors HTTPConstructors) {
	f := newWorkflowFixture(t, nil)
	r := pwbRegister(t, f, "preserved-reasons")
	w := workflowHTTP(t, constructors, f.c, "GET", "/v1/workflows/status?workflow="+r.WorkflowID, "operator", nil, nil)
	var initial contracts.WorkflowStatus
	if err := json.Unmarshal(w.Body.Bytes(), &initial); err != nil || w.Code != 200 || !strings.Contains(initial.Reason, "adapter unavailable") || !strings.Contains(initial.Reason, "awaiting 2") || pwbRaw(t, f.c, r.WorkflowID).Reason != "" {
		t.Fatal("unavailable approval masked blockers or persisted a transient reason", initial, err)
	}
	for _, tc := range []struct{ state, reason string }{{"stopped", "operator paused"}, {"completed", "application prescribed stop"}, {"active", "recorded adapter operational failure"}} {
		pwbExec(t, f.c.db, "UPDATE workflows SET state=?,reason=? WHERE id=?", tc.state, tc.reason, r.WorkflowID)
		for _, unavailable := range []bool{false, true} {
			s, err := f.c.readWorkflowStatus(context.Background(), r.WorkflowID, unavailable)
			if err != nil || s.State != tc.state || s.Reason != tc.reason || pwbRaw(t, f.c, r.WorkflowID).Reason != tc.reason {
				t.Fatal("projection replaced operational/application/control reason", s, err)
			}
		}
	}
	pwbExec(t, f.c.db, "UPDATE workflows SET state='active',reason='' WHERE id=?", r.WorkflowID)
	pwbExec(t, f.c.db, "INSERT INTO unit_attempts VALUES(?,?,1,?,0)", r.Initial.RunID, r.Initial.Units[0].UnitID, strings.Repeat("long operational reason ", 300))
	s, err := f.c.readWorkflowStatus(context.Background(), r.WorkflowID, true)
	if err != nil || len(s.Reason) > workflowReasonLimit || !strings.Contains(s.Reason, "additional blockers omitted") || !strings.Contains(s.Reason, "adapter unavailable") {
		t.Fatal("derived response reason was not bounded", len(s.Reason), err)
	}
}

type pwbHeldReader struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	source  *bytes.Reader
}

func (r *pwbHeldReader) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.entered) })
	<-r.release
	return r.source.Read(p)
}

func TestPerryWorkflowBlockersResponsiveDuringOwnedIngress(t *testing.T) {
	f := newWorkflowFixture(t, nil)
	r := pwbRegister(t, f, "responsive-blockers")
	body := []byte("admitted input transfer held outside SQL")
	hold := &pwbHeldReader{entered: make(chan struct{}), release: make(chan struct{}), source: bytes.NewReader(body)}
	var release sync.Once
	free := func() { release.Do(func() { close(hold.release) }) }
	done := make(chan struct{})
	var publicationErr error
	go func() {
		publicationErr = f.c.PublishArtifact(context.Background(), contracts.Hash(body), int64(len(body)), "", hold)
		close(done)
	}()
	defer func() {
		free()
		<-done
		if publicationErr != nil {
			t.Error("owned ingress did not join", publicationErr)
		}
	}()
	select {
	case <-hold.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("ingress did not reach its admitted payload reader")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s, err := f.c.WorkflowStatus(ctx, r.WorkflowID)
	if err != nil || !strings.Contains(s.Reason, "awaiting 2") {
		t.Fatal("status blocked behind payload ingress", err)
	}
	stopped, err := f.c.ControlWorkflow(ctx, contracts.WorkflowControl{SchemaVersion: 1, RequestID: "responsive-stop", WorkflowID: r.WorkflowID, ExpectedRevision: s.Revision, Action: "stop", TerminateAt: time.Now().Add(time.Minute)})
	if err != nil || stopped.State != "stopped" {
		t.Fatal("ordinary control blocked behind workflow status/ingress", err)
	}
	select {
	case <-done:
		t.Fatal("positive ingress hold was released before status/control completed")
	default:
	}
	// The deferred release/join runs before fixture root closure.
}
