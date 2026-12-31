package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type nativeRecoveryFixture struct {
	root     string
	runners  []*runner
	requests []contracts.NativeTerminationConfirmation
}

func newNativeRecoveryFixture(t *testing.T, owners int) nativeRecoveryFixture {
	t.Helper()
	root := t.TempDir()
	h, err := openHost(hostTestConfig(root))
	if err != nil {
		t.Fatal(err)
	}
	f := nativeRecoveryFixture{root: root}
	for owner := 0; owner < owners; owner++ {
		w := testWork()
		w.Assignment.AssignmentID = fmt.Sprintf("original-%d", owner)
		w.Assignment.StopNewUnitsAt = time.Now().UTC().Add(-3 * time.Hour)
		w.Assignment.TerminateAt = w.Assignment.StopNewUnitsAt.Add(time.Hour)
		w.Assignment.HandoffDeadline = w.Assignment.TerminateAt.Add(time.Hour)
		w.Package.Units = nil
		w.Units = nil
		for i := 0; i < 21; i++ {
			u := testWork().Units[0]
			u.UnitID = fmt.Sprintf("unit-%d", i)
			w.Units = append(w.Units, u)
			w.Package.Units = append(w.Package.Units, contracts.UnitRef{UnitID: u.UnitID, SpecDigest: u.SpecDigest})
		}
		w.Assignment.Units = w.Package.Units
		w.Assignment.PackageDigest, _ = contracts.Digest(*w.Package)
		r, err := h.receive(w)
		if err != nil {
			t.Fatal(err)
		}
		r.j.ProcessStarted = true
		r.j.Uncertain = true
		r.j.GateClosed = true
		for i := 0; i < 3; i++ {
			r.j.Started = append(r.j.Started, w.Units[i].UnitID)
		}
		for i := 0; i < 2; i++ {
			payload := fmt.Sprintf("retained-%d-%d", owner, i)
			digest := contracts.Hash([]byte(payload))
			if err = h.store.Publish(context.Background(), digest, int64(len(payload)), strings.NewReader(payload)); err != nil {
				t.Fatal(err)
			}
			r.j.Candidates = append(r.j.Candidates, contracts.Candidate{SchemaVersion: 1, UnitID: w.Units[i].UnitID, SpecDigest: w.Units[i].SpecDigest, AssignmentID: w.Assignment.AssignmentID, AttemptID: w.Assignment.AssignmentID, Outcome: "complete", Files: []contracts.ResultFile{{Path: "result.json", Artifact: contracts.Artifact{Digest: digest, Size: int64(len(payload)), MediaType: "application/json"}}}})
		}
		r.j.Delivered = 1
		r.j.ReceiptAcknowledged = true
		r.j.ReconcileRevision = 3
		if err = r.save(); err != nil {
			t.Fatal(err)
		}
		if err = os.Mkdir(filepath.Join(r.cfg.Root, "work"), 0700); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(r.cfg.Root, "work", "retained.txt"), []byte("original work bytes"), 0600); err != nil {
			t.Fatal(err)
		}
		f.runners = append(f.runners, r)
	}
	ownersByHash := map[string]string{}
	for _, r := range f.runners {
		id := r.j.Work.Assignment.AssignmentID
		ownersByHash[contracts.Hash([]byte(id))] = id
	}
	h.spool, err = openSpool(root, h.store, ownersByHash)
	if err != nil {
		t.Fatal(err)
	}
	if err = h.Close(); err != nil {
		t.Fatal(err)
	}
	f.refreshRequests(t)
	return f
}
func (f *nativeRecoveryFixture) refreshRequests(t *testing.T) {
	t.Helper()
	f.requests = nil
	q := CheckLocalQuiescence(f.root)
	if len(q.Assignments) != len(f.runners) {
		t.Fatalf("incomplete owner inspection: %+v", q)
	}
	for _, summary := range q.Assignments {
		f.requests = append(f.requests, contracts.NativeTerminationConfirmation{SchemaVersion: 1, RequestID: "confirm-" + summary.AssignmentID, WorkerID: q.WorkerID, SessionID: q.SessionID, AssignmentID: summary.AssignmentID, AssignmentDigest: summary.AssignmentDigest, ExpectedJournalDigest: summary.JournalDigest, ExecutionTerminated: true, EvidenceKind: "operator_exact_execution_terminated", Reason: "synthetic independent external confirmation"})
	}
}
func recoveryJournal(t *testing.T, root, id string, archived bool) journal {
	t.Helper()
	namespace := "active"
	if archived {
		namespace = "completed"
	}
	b, err := os.ReadFile(filepath.Join(root, namespace, contracts.Hash([]byte(id)), "journal.json"))
	if err != nil {
		t.Fatal(err)
	}
	var j journal
	if err = json.Unmarshal(b, &j); err != nil {
		t.Fatal(err)
	}
	return j
}
func recoveryJournalBytes(t *testing.T, r *runner) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(r.cfg.Root, "journal.json"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type nativeRecoveryPeer struct {
	mu        sync.Mutex
	t         *testing.T
	root      string
	proofs    map[string]contracts.NativeTerminationConfirmation
	calls     map[string]int
	final     map[string]contracts.FinalReport
	state     string
	failFinal bool
}

func (p *nativeRecoveryPeer) client() *controllerclient.Client {
	return &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.calls[req.URL.Path]++
		body := `{"schema_version":1,"received":true}`
		switch req.URL.Path {
		case "/v1/reconcile":
			var report contracts.ReconcileRequest
			if err := json.NewDecoder(req.Body).Decode(&report); err != nil {
				return nil, err
			}
			proof, ok := p.proofs[report.AssignmentID]
			if !ok || report.Termination == nil || *report.Termination != proof || !report.Quiescent || !report.ProcessStarted || len(report.Started) != 3 || len(report.CandidateDigests) != 2 {
				return nil, errors.New("original reconciliation/proof changed")
			}
			j := recoveryJournal(p.t, p.root, report.AssignmentID, false)
			if j.Termination == nil || *j.Termination != proof || !j.GateClosed || !j.Quiescent || j.Uncertain {
				return nil, errors.New("network preceded durable positive proof")
			}
			state := p.state
			if state == "" {
				state = "quiescent_pending_delivery"
			}
			body = fmt.Sprintf(`{"schema_version":1,"state":%q}`, state)
		case "/v1/control/poll":
			body = `{"schema_version":1,"assignment_id":"` + p.assignmentFromReceipt(req) + `","revision":0}`
		case "/v1/candidate":
			var report contracts.CandidateReport
			if err := json.NewDecoder(req.Body).Decode(&report); err != nil {
				return nil, err
			}
			if report.Candidate.UnitID != "unit-1" {
				return nil, errors.New("already delivered prefix replayed")
			}
			digest, _ := contracts.Digest(report.Candidate)
			body = `{"schema_version":1,"raw_published":"` + digest + `"}`
		case "/v1/final":
			var final contracts.FinalReport
			if err := json.NewDecoder(req.Body).Decode(&final); err != nil {
				return nil, err
			}
			if len(final.Completed) != 2 || len(final.Interrupted) != 1 || len(final.NeverStarted) != 18 {
				return nil, errors.New("original FINAL partition changed")
			}
			p.final[final.AssignmentID] = final
			body = `{"schema_version":1,"quiescent":true}`
			if p.failFinal {
				p.failFinal = false
				return &http.Response{StatusCode: 200, Body: &nativeRecoveryCloseFault{Reader: strings.NewReader(body)}, Header: make(http.Header)}, nil
			}
		default:
			if req.Method != "PUT" || !strings.HasPrefix(req.URL.Path, "/v1/artifacts/") {
				return nil, fmt.Errorf("unexpected recovery operation %s", req.URL.Path)
			}
			payload, err := io.ReadAll(req.Body)
			if err != nil {
				return nil, err
			}
			if contracts.Hash(payload) != strings.TrimPrefix(req.URL.Path, "/v1/artifacts/") {
				return nil, errors.New("retained candidate bytes changed")
			}
			body = `{"schema_version":1,"published":true}`
		case "/v1/receipt":
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
	})}}
}
func (p *nativeRecoveryPeer) assignmentFromReceipt(req *http.Request) string {
	var r contracts.Receipt
	if err := json.NewDecoder(req.Body).Decode(&r); err != nil {
		p.t.Error(err)
	}
	return r.AssignmentID
}

type nativeRecoveryCloseFault struct{ io.Reader }

func (*nativeRecoveryCloseFault) Close() error { return errors.New("synthetic lost acknowledgment") }
func newNativeRecoveryPeer(t *testing.T, f nativeRecoveryFixture) *nativeRecoveryPeer {
	p := &nativeRecoveryPeer{t: t, root: f.root, proofs: map[string]contracts.NativeTerminationConfirmation{}, calls: map[string]int{}, final: map[string]contracts.FinalReport{}}
	for _, r := range f.requests {
		p.proofs[r.AssignmentID] = r
	}
	return p
}
func recoveryConfig(f nativeRecoveryFixture, p *nativeRecoveryPeer) NativeRecoveryConfig {
	return NativeRecoveryConfig{Root: f.root, Client: p.client(), MaxArtifactBytes: 1 << 20}
}

func TestNativeRecoveryAllOriginalOwnersIndependent(t *testing.T) {
	f := newNativeRecoveryFixture(t, 3)
	p := newNativeRecoveryPeer(t, f)
	original := make([][]byte, 3)
	for i, r := range f.runners {
		original[i] = recoveryJournalBytes(t, r)
	}
	q := CheckLocalQuiescence(f.root)
	if q.State != "uncertain" || len(q.Assignments) != 3 || q.PendingDelivery != 6 {
		t.Fatal(q)
	}
	for i, request := range f.requests {
		result, err := RecoverTerminated(context.Background(), recoveryConfig(f, p), request)
		if err != nil {
			t.Fatal(err)
		}
		if !result.Archived || !result.FinalAcknowledged || result.Candidates != 2 || result.Delivered != 2 || result.Completed != 2 || result.Interrupted != 1 || result.NeverStarted != 18 {
			t.Fatal(result)
		}
		archived := recoveryJournal(t, f.root, request.AssignmentID, true)
		before := f.runners[i].j
		if archived.Work.Assignment.SessionID != before.Work.Assignment.SessionID || !archived.Work.Assignment.HandoffDeadline.Equal(before.Work.Assignment.HandoffDeadline) || archived.ProcessStarted != before.ProcessStarted || len(archived.Started) != 3 || len(archived.Candidates) != 2 {
			t.Fatal("original rights/history changed")
		}
		work, err := os.ReadFile(filepath.Join(f.root, "completed", contracts.Hash([]byte(request.AssignmentID)), "work", "retained.txt"))
		if err != nil || string(work) != "original work bytes" {
			t.Fatal("work not retained", err)
		}
		for other := i + 1; other < 3; other++ {
			if string(original[other]) != string(recoveryJournalBytes(t, f.runners[other])) {
				t.Fatal("unselected owner mutated")
			}
		}
		q = CheckLocalQuiescence(f.root)
		if i < 2 && (q.State != "uncertain" || len(q.Assignments) != 2-i) {
			t.Fatal("one owner confirmation admitted other uncertain owners", q)
		}
	}
	if q.State != "quiescent" || q.PendingDelivery != 0 {
		t.Fatal(q)
	}
	// A consumed exact proof is a receipt, even though its original journal token
	// is stale and no client is available. Different bodies never reuse it.
	replay, err := RecoverTerminated(context.Background(), NativeRecoveryConfig{Root: f.root, MaxArtifactBytes: 1 << 20}, f.requests[0])
	if err != nil || !replay.Archived {
		t.Fatal(replay, err)
	}
	conflict := f.requests[0]
	conflict.Reason = "different confirmation"
	if _, err = RecoverTerminated(context.Background(), recoveryConfig(f, p), conflict); err == nil {
		t.Fatal("conflicting archived proof accepted")
	}
	if len(p.final) != 3 {
		t.Fatal("missing original finals", p.final)
	}
}

func TestNativeRecoveryControllerRefusalAndSameProofResume(t *testing.T) {
	for _, state := range []string{"uncertain", "owned"} {
		t.Run(state, func(t *testing.T) {
			f := newNativeRecoveryFixture(t, 1)
			p := newNativeRecoveryPeer(t, f)
			p.state = state
			partial, err := RecoverTerminated(context.Background(), recoveryConfig(f, p), f.requests[0])
			if err == nil {
				t.Fatal("controller did not accept proof")
			}
			if partial.RequestID != f.requests[0].RequestID || partial.FinalAcknowledged || partial.Archived || partial.Delivered != 1 {
				t.Fatal("durable proof progress not reported truthfully", partial)
			}
			j := recoveryJournal(t, f.root, f.requests[0].AssignmentID, false)
			if !j.Quiescent || j.Uncertain || !j.GateClosed || j.Termination == nil || j.Delivered != 1 || j.FinalSent {
				t.Fatal("refusal corrupted positive proof/history", j)
			}
			if p.calls["/v1/receipt"] != 0 || p.calls["/v1/candidate"] != 0 || p.calls["/v1/final"] != 0 {
				t.Fatal("delivery before proof acceptance", p.calls)
			}
			conflict := f.requests[0]
			conflict.RequestID = "other"
			if _, err := RecoverTerminated(context.Background(), recoveryConfig(f, p), conflict); err == nil {
				t.Fatal("different proof consumed")
			}
			p.state = ""
			result, err := RecoverTerminated(context.Background(), recoveryConfig(f, p), f.requests[0])
			if err != nil || !result.Archived {
				t.Fatal(result, err)
			}
		})
	}
}

func TestNativeRecoveryFinalLostACKResumesWithoutChangingPartition(t *testing.T) {
	f := newNativeRecoveryFixture(t, 1)
	p := newNativeRecoveryPeer(t, f)
	p.failFinal = true
	if _, err := RecoverTerminated(context.Background(), recoveryConfig(f, p), f.requests[0]); err == nil {
		t.Fatal("lost final ACK hidden")
	}
	j := recoveryJournal(t, f.root, f.requests[0].AssignmentID, false)
	if j.FinalSent || j.Delivered != 2 || j.Termination == nil {
		t.Fatal(j)
	}
	originalFinal := p.final[f.requests[0].AssignmentID]
	result, err := RecoverTerminated(context.Background(), recoveryConfig(f, p), f.requests[0])
	if err != nil || !result.Archived {
		t.Fatal(result, err)
	}
	before, _ := json.Marshal(originalFinal)
	after, _ := json.Marshal(p.final[f.requests[0].AssignmentID])
	if string(before) != string(after) || p.calls["/v1/final"] != 2 || p.calls["/v1/candidate"] != 1 {
		t.Fatal("ACK replay changed history", p.calls)
	}
}

func TestNativeRecoveryRejectsUnsafeInputsWithoutJournalMutation(t *testing.T) {
	for _, name := range []string{"false-proof", "stale", "worker", "session", "assignment-digest", "missing-candidate", "finite", "legacy", "missing-identity", "symlink-root", "symlink-identity", "symlink-journal", "symlink-lock", "symlink-active", "corrupt-other-owner", "busy", "cancelled", "missing-ledger", "empty-ledger"} {
		t.Run(name, func(t *testing.T) {
			f := newNativeRecoveryFixture(t, 2)
			p := newNativeRecoveryPeer(t, f)
			cfg := recoveryConfig(f, p)
			request := f.requests[0]
			ctx := context.Background()
			before := recoveryJournalBytes(t, f.runners[0])
			switch name {
			case "false-proof":
				request.ExecutionTerminated = false
			case "stale":
				request.ExpectedJournalDigest = contracts.Hash([]byte("stale"))
			case "worker":
				request.WorkerID = "different"
			case "session":
				request.SessionID = "different"
			case "assignment-digest":
				request.AssignmentDigest = contracts.Hash([]byte("different"))
			case "missing-candidate":
				if err := os.Remove(filepath.Join(f.root, "blobs", f.runners[0].j.Candidates[0].Files[0].Artifact.Digest)); err != nil {
					t.Fatal(err)
				}
			case "finite":
				r := f.runners[0]
				r.j.Finite = &finiteJournal{BundleID: "bundle", BundleDigest: contracts.Hash([]byte("bundle")), ExportRevision: 1, RawAcknowledged: []string{}}
				r.j.Delivered = 0
				if err := r.save(); err != nil {
					t.Fatal(err)
				}
				before = recoveryJournalBytes(t, r)
				request.ExpectedJournalDigest = contracts.Hash(before)
			case "legacy":
				if err := os.WriteFile(filepath.Join(f.root, "journal.json"), before, 0600); err != nil {
					t.Fatal(err)
				}
			case "missing-identity":
				if err := os.Remove(filepath.Join(f.root, "identity.json")); err != nil {
					t.Fatal(err)
				}
			case "symlink-root":
				alias := filepath.Join(t.TempDir(), "alias")
				if err := os.Symlink(f.root, alias); err != nil {
					t.Fatal(err)
				}
				cfg.Root = alias
			case "symlink-identity", "symlink-journal", "symlink-lock", "symlink-active":
				path := filepath.Join(f.root, "identity.json")
				if name == "symlink-journal" {
					path = filepath.Join(f.runners[0].cfg.Root, "journal.json")
				}
				if name == "symlink-lock" {
					path = filepath.Join(f.root, "agent.lock")
				}
				if name == "symlink-active" {
					path = filepath.Join(f.root, "active")
				}
				target := path + "-original"
				if err := os.Rename(path, target); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, path); err != nil {
					t.Fatal(err)
				}
			case "corrupt-other-owner":
				if err := os.WriteFile(filepath.Join(f.runners[1].cfg.Root, "journal.json"), []byte("invalid"), 0600); err != nil {
					t.Fatal(err)
				}
			case "busy":
				lock, err := lockExistingHost(f.root)
				if err != nil {
					t.Fatal(err)
				}
				defer lock.Close()
			case "cancelled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			case "missing-ledger":
				if err := os.Remove(filepath.Join(f.root, "spool.sqlite")); err != nil {
					t.Fatal(err)
				}
			case "empty-ledger":
				if err := os.WriteFile(filepath.Join(f.root, "spool.sqlite"), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := RecoverTerminated(ctx, cfg, request); err == nil {
				t.Fatal("unsafe recovery accepted")
			}
			if string(before) != string(recoveryJournalBytes(t, f.runners[0])) {
				t.Fatal("rejection mutated selected journal")
			}
			if len(p.calls) != 0 {
				t.Fatal("unsafe preflight contacted controller", p.calls)
			}
		})
	}
}

func TestNativeRecoveryAbsentRootNeverCreated(t *testing.T) {
	f := newNativeRecoveryFixture(t, 1)
	root := filepath.Join(t.TempDir(), "absent")
	if _, err := RecoverTerminated(context.Background(), NativeRecoveryConfig{Root: root, MaxArtifactBytes: 1 << 20}, f.requests[0]); err == nil {
		t.Fatal("absent root accepted")
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("created fresh state", err)
	}
}
