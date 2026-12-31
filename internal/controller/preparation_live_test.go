package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func liveRetireRequest(view contracts.PreparationInspection) contracts.PreparationRetireRequest {
	r := preparationRequest(view.Owner)
	r.ManagedGeneration = view.Admission.Generation
	revision := view.Admission.Revision
	r.ManagedRevision = &revision
	return r
}
func liveUnknownChild(t *testing.T, c *Controller, reference string) *ChildClaim {
	t.Helper()
	claim, err := c.ReserveControllerChild(context.Background(), "validator", reference, contracts.ResourceVector{})
	if err != nil {
		t.Fatal(err)
	}
	if err = claim.Started(context.Background()); err != nil {
		t.Fatal(err)
	}
	return claim
}
func ScenarioLivePreparationHTTPClosedPresenceAndOperatorBoundary(t *testing.T, constructors HTTPConstructors) {
	f, _, _ := preparationFixture(t, true, true)
	s := setManagedGate(t, f.c, true)
	wire := workflowWire(t, constructors, f.c, nil)
	for _, tail := range []string{"", `,"closed":null`, `,"closed":false,"closed":true`, `,"closed":false,"unknown":1`} {
		body := json.RawMessage(fmt.Sprintf(`{"schema_version":1,"request_id":"bad-control","generation":%q,"expected_revision":%d%s}`, s.Generation, s.Revision, tail))
		if err := wire.operator.Do(context.Background(), "POST", "/v1/managed-preparation", body, nil); err == nil {
			t.Fatal("malformed/missing closed changed admission", string(body))
		}
	}
	var current contracts.ManagedPreparationStatus
	if err := wire.operator.Do(context.Background(), "GET", "/v1/managed-preparation", nil, &current); err != nil || !current.Closed || current.Revision != s.Revision {
		t.Fatal("rejected control resumed gate", current, err)
	}
	if err := wire.worker.Do(context.Background(), "GET", "/v1/managed-preparation", nil, nil); err == nil {
		t.Fatal("worker accessed admission control")
	}
	open := false
	r := contracts.ManagedPreparationControl{SchemaVersion: 1, RequestID: "explicit-resume", Generation: s.Generation, ExpectedRevision: s.Revision, Closed: &open}
	if err := wire.operator.Do(context.Background(), "POST", "/v1/managed-preparation", r, &current); err != nil || current.Closed || current.Drained || current.Revision != s.Revision+1 {
		t.Fatal("explicit false/resume failed", current, err)
	}
}

func ScenarioLivePreparationProjectionRetirementPreservesUnrelatedUnknownAndSecrets(t *testing.T, constructors HTTPConstructors) {
	for _, prior := range []bool{false, true} {
		name := "inactive"
		if prior {
			name = "prior-instance"
		}
		t.Run(name, func(t *testing.T) {
			f, owner, env := preparationFixture(t, true, true)
			fcSubmit(t, f.c, "unrelated-child-run", nil)
			f.request.RequestID = "unrelated-child-plan"
			f.request.BundleID = "unrelated-child-bundle"
			_, unrelated := fcPlan(t, f)
			drAcceptMembers(t, f.c, unrelated, 1)
			var unrelatedCandidate string
			if err := f.c.db.QueryRow("SELECT candidate FROM acceptances WHERE run_id=?", "unrelated-child-run").Scan(&unrelatedCandidate); err != nil {
				t.Fatal(err)
			}
			unknown := liveUnknownChild(t, f.c, unrelatedCandidate)
			if prior {
				owner.ActiveInstance = "actual-prior-instance"
				tx, err := f.c.db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				if err = managedSave(tx, owner); err != nil {
					t.Fatal(err)
				}
				if err = tx.Commit(); err != nil {
					t.Fatal(err)
				}
			}
			var checkpoint, ownerBefore []byte
			if err := f.c.db.QueryRow("SELECT input_stage,manifest FROM managed_sessions WHERE id=?", owner.ID).Scan(&checkpoint, &ownerBefore); err != nil {
				t.Fatal(err)
			}
			setManagedGate(t, f.c, true)
			wire := workflowWire(t, constructors, f.c, nil)
			var view contracts.PreparationInspection
			if err := wire.operator.Do(context.Background(), "GET", "/v1/preparations/"+owner.ID, nil, &view); err != nil {
				t.Fatal(err)
			}
			if !view.Owner.CanRetire || !view.Admission.Drained || len(view.Owner.Uploads) == 0 || !view.Owner.Uploads[0].Started || view.Owner.Uploads[0].Complete || !view.Owner.Uploads[0].HandlePresent || view.Owner.Uploads[0].Origin != "https://uploads.invalid" {
				t.Fatal("safe qualified projection lost facts", view)
			}
			if prior && view.Owner.OperationState != "prior_instance" {
				t.Fatal("prior marker not projected", view.Owner.OperationState)
			}
			body := string(encoded(view))
			for _, secret := range []string{"PRIVATE", "private-capability-path", "credential=", "Token", "CreateURL"} {
				if strings.Contains(body, secret) {
					t.Fatal("private capability leaked", secret)
				}
			}
			var afterRead, ownerAfterRead []byte
			if err := f.c.db.QueryRow("SELECT input_stage,manifest FROM managed_sessions WHERE id=?", owner.ID).Scan(&afterRead, &ownerAfterRead); err != nil || !bytes.Equal(checkpoint, afterRead) || !bytes.Equal(ownerBefore, ownerAfterRead) {
				t.Fatal("GET mutated checkpoint or reconciled stale owner marker", err)
			}
			if err := wire.worker.Do(context.Background(), "GET", "/v1/preparations/"+owner.ID, nil, nil); err == nil {
				t.Fatal("worker accessed private administrative projection")
			}
			r := liveRetireRequest(view)
			var result contracts.PreparationRetireResult
			if err := wire.operator.Do(context.Background(), "POST", "/v1/preparation-retire", r, &result); err != nil {
				t.Fatal(err)
			}
			if result.RetiredMembers != len(env.Bundle.Members) || result.RefundedUnits != 2 || result.ClosureReason != cpuOperatorAbandonedPreSubmit {
				t.Fatal("wrong scoped retirement", result)
			}
			var replay contracts.PreparationRetireResult
			if err := wire.operator.Do(context.Background(), "POST", "/v1/preparation-retire", r, &replay); err != nil || result != replay {
				t.Fatal("retirement receipt replay changed", err)
			}
			var held int
			if err := f.c.db.QueryRow("SELECT exited FROM validator_claims WHERE id=?", unknown.id).Scan(&held); err != nil || held != 0 {
				t.Fatal("unrelated unknown child cleared", held, err)
			}
			var after []byte
			if err := f.c.db.QueryRow("SELECT input_stage FROM managed_sessions WHERE id=?", owner.ID).Scan(&after); err != nil || !bytes.Equal(checkpoint, after) {
				t.Fatal("unknown upload/checkpoint changed", err)
			}
		})
	}
}
func TestLivePreparationRejectsCurrentOperationContradictionsAndFenceChanges(t *testing.T) {
	for _, mode := range []string{"open", "active-current", "submitting", "execution", "hint", "candidate", "receipt", "final", "allocation", "charge", "matched-child", "missing-child-candidate", "unsupported-continuation", "checkpoint", "token", "generation", "revision"} {
		t.Run(mode, func(t *testing.T) {
			f, owner, env := preparationFixture(t, true, true)
			setManagedGate(t, f.c, true)
			a := env.Bundle.Members[0].Work.Assignment
			exec := func(q string, args ...any) {
				if _, err := f.c.db.Exec(q, args...); err != nil {
					t.Fatal(err)
				}
			}
			switch mode {
			case "active-current", "submitting", "execution", "hint":
				switch mode {
				case "active-current":
					owner.ActiveInstance = f.c.instance
				case "submitting":
					owner.Phase = ManagedSubmitting
				case "execution":
					owner.Execution = &kaggle.Ref{Owner: "synthetic", Slug: "execution", Version: 1, Private: true}
				case "hint":
					owner.CandidateExecution = &kaggle.Ref{Owner: "synthetic", Slug: "hint", Version: 1, Private: true}
				}
				tx, err := f.c.db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				if err = managedSave(tx, owner); err != nil {
					t.Fatal(err)
				}
				if err = tx.Commit(); err != nil {
					t.Fatal(err)
				}
			case "candidate":
				candidate, _ := singleCandidate(*a, env.Bundle.Members[0].Work.Units[0])
				digest, _ := contracts.Digest(candidate)
				exec("INSERT INTO candidates(digest,run_id,unit_id,assignment_id,manifest,output_digest,state) VALUES(?,?,?,?,?,'synthetic','pending')", digest, a.RunID, a.Units[0].UnitID, a.AssignmentID, encoded(candidate))
			case "receipt":
				exec("UPDATE assignments SET receipt=1 WHERE id=?", a.AssignmentID)
			case "final":
				exec("UPDATE assignments SET final='{}' WHERE id=?", a.AssignmentID)
			case "allocation":
				exec("UPDATE allocation_reservations SET cpu=cpu+1 WHERE assignment_id=?", a.AssignmentID)
			case "charge":
				exec("DELETE FROM assignment_unit_charges WHERE assignment_id=?", a.AssignmentID)
			case "matched-child":
				liveUnknownChild(t, f.c, a.AssignmentID)
			case "missing-child-candidate":
				liveUnknownChild(t, f.c, contracts.Hash([]byte("missing valid-shaped candidate digest")))
			case "unsupported-continuation":
				claim, err := f.c.ReserveControllerChild(context.Background(), "continuation", "unmapped-workflow", contracts.ResourceVector{})
				if err != nil {
					t.Fatal(err)
				}
				if err = claim.Started(context.Background()); err != nil {
					t.Fatal(err)
				}
			case "checkpoint":
				exec("UPDATE managed_sessions SET input_stage='{}' WHERE id=?", owner.ID)
			}
			view, err := f.c.InspectManagedPreparation(context.Background(), owner.ID)
			if err != nil {
				t.Fatal(err)
			}
			r := liveRetireRequest(view)
			if r.ExpectedInspectionToken == "" {
				r.ExpectedInspectionToken = contracts.Hash([]byte("invalid"))
			}
			switch mode {
			case "open":
				setManagedGate(t, f.c, false)
			case "token":
				r.ExpectedInspectionToken = contracts.Hash([]byte("stale"))
			case "generation":
				r.ManagedGeneration = "old-generation"
			case "revision":
				n := *r.ManagedRevision + 1
				r.ManagedRevision = &n
			}
			if _, err = f.c.RetireManagedPreparation(context.Background(), r); err == nil {
				t.Fatal("unsafe target retirement accepted", mode)
			}
			stored, err := f.c.ManagedSession(context.Background(), owner.ID)
			if err != nil || stored.Phase == ManagedClosed {
				t.Fatal("failed retirement changed original", stored, err)
			}
		})
	}
}
func TestLivePreparationRetirementFencesResumeThroughCommit(t *testing.T) {
	f, owner, _ := preparationFixture(t, true, true)
	setManagedGate(t, f.c, true)
	view, err := f.c.InspectManagedPreparation(context.Background(), owner.ID)
	if err != nil {
		t.Fatal(err)
	}
	r := liveRetireRequest(view)
	entered, release := make(chan struct{}), make(chan struct{})
	defer ingressUnblock(release)
	f.c.testCommitBoundary = func(op string, committed bool) error {
		if op == "request" && !committed {
			close(entered)
			<-release
		}
		return nil
	}
	defer func() { f.c.testCommitBoundary = nil }()
	done := make(chan error, 1)
	go func() { _, err := f.c.RetireManagedPreparation(context.Background(), r); done <- err }()
	ingressWait(t, entered)
	open := false
	resumed := make(chan error, 1)
	go func() {
		_, err := f.c.ControlManagedPreparation(context.Background(), contracts.ManagedPreparationControl{SchemaVersion: 1, RequestID: "resume-during-retire", Generation: view.Admission.Generation, ExpectedRevision: view.Admission.Revision, Closed: &open})
		resumed <- err
	}()
	select {
	case err = <-resumed:
		t.Fatal("resume crossed retirement commit fence", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if err = <-resumed; err != nil {
		t.Fatal(err)
	}
}
func TestLivePreparationRetirementRollbackAndReplay(t *testing.T) {
	for _, committed := range []bool{false, true} {
		name := "rollback"
		if committed {
			name = "lost-reply"
		}
		t.Run(name, func(t *testing.T) {
			f, owner, _ := preparationFixture(t, true, true)
			setManagedGate(t, f.c, true)
			view, err := f.c.InspectManagedPreparation(context.Background(), owner.ID)
			if err != nil {
				t.Fatal(err)
			}
			r := liveRetireRequest(view)
			fault := errors.New("synthetic retirement commit failure")
			f.c.testCommitBoundary = func(op string, done bool) error {
				if op == "request" && done == committed {
					return fault
				}
				return nil
			}
			if _, err = f.c.RetireManagedPreparation(context.Background(), r); !errors.Is(err, fault) {
				t.Fatal(err)
			}
			f.c.testCommitBoundary = nil
			if !committed {
				again, err := f.c.InspectManagedPreparation(context.Background(), owner.ID)
				if err != nil || again.Owner.InspectionToken != view.Owner.InspectionToken || !again.Owner.CanRetire {
					t.Fatal("rollback changed original proof", again, err)
				}
			}
			if _, err = f.c.RetireManagedPreparation(context.Background(), r); err != nil {
				t.Fatal("same-request recovery failed", err)
			}
		})
	}
}
