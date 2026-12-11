package agent

import (
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func nativeOmittedRecoveryFixture(t *testing.T, cached bool) nativeRecoveryFixture {
	t.Helper()
	f := newNativeRecoveryFixture(t, 1)
	r := f.runners[0]
	budget := admissionBudget()
	a := r.j.Work.Assignment
	a.Profile = budget.Profiles[0].ID
	a.Allocation = budget.Profiles[0].Allocation
	r.j.Work.Budget = &budget
	a.StopNewUnitsAt, a.TerminateAt, a.HandoffDeadline = time.Time{}, time.Time{}, time.Time{}
	digest, _ := contracts.Digest(*a)
	if cached {
		r.j.NativeClockAssignmentDigest = digest
	}
	r.j.Control = contracts.AssignmentControl{SchemaVersion: 1, AssignmentID: a.AssignmentID, Revision: 1, Action: "drain", TerminateAt: time.Now().UTC().Add(-time.Hour)}
	if err := r.save(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(f.root, "active.json")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var inventory hostInventory
	if err = json.Unmarshal(b, &inventory); err != nil {
		t.Fatal(err)
	}
	inventory.Entries[0].Digest = digest
	if err = durable(path, inventory); err != nil {
		t.Fatal(err)
	}
	f.refreshRequests(t)
	return f
}

func TestNativeOmittedRecoveryUsesExistingProofWithoutRegistrationOrControls(t *testing.T) {
	f := nativeOmittedRecoveryFixture(t, true)
	p := newNativeRecoveryPeer(t, f)
	cfg := recoveryConfig(f, p)
	base := cfg.Client.HTTP.Transport
	cfg.Client.HTTP.Transport = testTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/v1/control/poll" || req.URL.Path == "/v1/register" {
			return nil, errors.New("quiescent recovery renewed execution authority")
		}
		response, err := base.RoundTrip(req)
		if err != nil || req.URL.Path != "/v1/reconcile" {
			return response, err
		}
		var result contracts.ReconcileResult
		err = json.NewDecoder(response.Body).Decode(&result)
		err = errors.Join(err, response.Body.Close())
		if err != nil {
			return nil, err
		}
		result.NativeClockOmission = true
		return shutdownResponse(result)
	})
	result, err := RecoverTerminated(context.Background(), cfg, f.requests[0])
	if err != nil || !result.FinalAcknowledged || !result.Archived || result.Completed != 2 || result.Interrupted != 1 || result.NeverStarted != 18 {
		t.Fatal(result, err)
	}
	j := recoveryJournal(t, f.root, f.requests[0].AssignmentID, true)
	if !j.Work.Assignment.ExecutionClocksOmitted() || j.NativeClockAssignmentDigest != f.requests[0].AssignmentDigest || j.Control.Revision != 1 || len(j.Started) != 3 || len(j.Candidates) != 2 {
		t.Fatal("omitted recovery changed original control/history", j)
	}
	if p.calls["/v1/control/poll"] != 0 || p.calls["/v1/register"] != 0 {
		t.Fatal(p.calls)
	}
}

func TestNativeOmittedUnknownReceiveCannotUseExternalProofToInventAuthority(t *testing.T) {
	f := nativeOmittedRecoveryFixture(t, false)
	p := newNativeRecoveryPeer(t, f)
	before := recoveryJournalBytes(t, f.runners[0])
	result, err := RecoverTerminated(context.Background(), recoveryConfig(f, p), f.requests[0])
	if err == nil || result.SchemaVersion != 0 || len(p.calls) != 0 {
		t.Fatal("external Mac proof authorized unknown omitted context", result, err, p.calls)
	}
	if string(before) != string(recoveryJournalBytes(t, f.runners[0])) {
		t.Fatal("unknown omitted prefix became locally quiescent")
	}
}
