package agent

import (
	"bytes"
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
	"testing"
)

type closedRecoveryFixture struct {
	nativeRecoveryFixture
	candidate contracts.Candidate
	budget    contracts.HostBudget
	manifest  string
}

func newClosedRecoveryFixture(t *testing.T) closedRecoveryFixture {
	t.Helper()
	h, err := openHost(hostTestConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	budget := admissionBudget()
	w := testWork()
	w.Budget = &budget
	w.Assignment.Profile = budget.Profiles[0].ID
	w.Assignment.Allocation = budget.Profiles[0].Allocation
	w.Assignment.PolicyRevision = budget.PolicyRevision
	w.Units, w.Package.Units = nil, nil
	for i := 0; i < 17; i++ {
		u := testWork().Units[0]
		u.UnitID = fmt.Sprintf("closed-unit-%d", i)
		u.SpecDigest = contracts.Hash([]byte(u.UnitID))
		w.Units = append(w.Units, u)
		w.Package.Units = append(w.Package.Units, contracts.UnitRef{UnitID: u.UnitID, SpecDigest: u.SpecDigest})
	}
	w.Assignment.Units = w.Package.Units
	w.Assignment.PackageDigest, _ = contracts.Digest(*w.Package)
	r, err := h.receive(w)
	if err != nil {
		t.Fatal(err)
	}
	r.j.ProcessStarted, r.j.AllocationAdmitted, r.j.Uncertain, r.j.GateClosed = true, true, true, true
	r.j.ReceiptAcknowledged = true
	for i, u := range w.Assignment.Units {
		r.j.Started = append(r.j.Started, u.UnitID)
		if i == 16 {
			break
		}
		body := []byte(fmt.Sprintf("original retained result %d", i))
		ref := contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/json"}
		if err := h.store.Publish(context.Background(), ref.Digest, ref.Size, bytes.NewReader(body)); err != nil {
			t.Fatal(err)
		}
		r.j.Candidates = append(r.j.Candidates, contracts.Candidate{SchemaVersion: 1, UnitID: u.UnitID, SpecDigest: u.SpecDigest, AssignmentID: w.Assignment.AssignmentID, AttemptID: w.Assignment.AssignmentID, Outcome: "complete", Files: []contracts.ResultFile{{Path: "result.json", Artifact: ref}}})
	}
	r.j.Delivered = 16
	if err := r.save(); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(r.cfg.Root, "work", "output")
	if err := os.MkdirAll(output, 0700); err != nil {
		t.Fatal(err)
	}
	body := []byte("original CLOSED result seventeen, no recomputation")
	ref := contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/json"}
	if err := os.WriteFile(filepath.Join(output, "result.json"), body, 0600); err != nil {
		t.Fatal(err)
	}
	candidate := contracts.Candidate{SchemaVersion: 1, UnitID: w.Assignment.Units[16].UnitID, SpecDigest: w.Assignment.Units[16].SpecDigest, AssignmentID: w.Assignment.AssignmentID, AttemptID: w.Assignment.AssignmentID, Outcome: "complete", Files: []contracts.ResultFile{{Path: "result.json", Artifact: ref}}}
	if err := durable(filepath.Join(output, "closed.json"), candidate); err != nil {
		t.Fatal(err)
	}
	if err := h.initializeLocalSpool(); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	f := closedRecoveryFixture{nativeRecoveryFixture: nativeRecoveryFixture{root: h.cfg.Root, runners: []*runner{r}}, candidate: candidate, budget: budget, manifest: filepath.Join(output, "closed.json")}
	f.refreshRequests(t)
	f.requests[0].ClosedManifestPath = "closed.json"
	f.requests[0].ClosedCandidateDigest, _ = contracts.Digest(candidate)
	return f
}

type closedRecoveryPeer struct {
	t                                     *testing.T
	f                                     *closedRecoveryFixture
	budgetReads, puts, finals, candidates int
	failBudget                            bool
	failCandidate                         bool
	terminal                              bool
	beforeBudget                          func()
}

func (p *closedRecoveryPeer) config() NativeRecoveryConfig {
	return NativeRecoveryConfig{Root: p.f.root, MaxArtifactBytes: 1 << 20, Client: &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
		var response any = contracts.Acknowledgment{SchemaVersion: 1, Received: true}
		switch req.URL.Path {
		case "/v1/reconcile":
			var report contracts.ReconcileRequest
			if err := contracts.Decode(req.Body, &report); err != nil {
				return nil, err
			}
			j := recoveryJournal(p.t, p.f.root, p.f.requests[0].AssignmentID, false)
			if report.Termination == nil || *report.Termination != p.f.requests[0] || j.Termination == nil || *j.Termination != p.f.requests[0] || !j.Quiescent || j.Uncertain || !j.GateClosed || len(report.Started) != 17 {
				return nil, errors.New("recovery identity/proof/grant prefix changed")
			}
			state := "quiescent_pending_delivery"
			if p.terminal {
				state = "terminal"
			}
			response = contracts.ReconcileResult{SchemaVersion: 1, State: state}
		case "/v1/worker-budget":
			p.budgetReads++
			if p.beforeBudget != nil {
				p.beforeBudget()
			}
			if p.failBudget {
				return &http.Response{StatusCode: 403, Body: io.NopCloser(strings.NewReader("denied")), Header: make(http.Header)}, nil
			}
			if req.Method != "GET" || req.URL.Query().Get("assignment") != p.f.requests[0].AssignmentID || req.URL.Query().Get("session") != p.f.requests[0].SessionID {
				return nil, errors.New("budget read not bound to original owner")
			}
			response = p.f.budget
		case "/v1/candidate":
			p.candidates++
			if p.failCandidate {
				return &http.Response{StatusCode: 403, Body: io.NopCloser(strings.NewReader("denied")), Header: make(http.Header)}, nil
			}
			var report contracts.CandidateReport
			if err := contracts.Decode(req.Body, &report); err != nil {
				return nil, err
			}
			digest, _ := contracts.Digest(report.Candidate)
			if digest != p.f.requests[0].ClosedCandidateDigest {
				return nil, errors.New("retained prefix replayed or selected result changed")
			}
			response = contracts.Acknowledgment{SchemaVersion: 1, RawPublished: digest}
		case "/v1/final":
			p.finals++
			var report contracts.FinalReport
			if err := contracts.Decode(req.Body, &report); err != nil {
				return nil, err
			}
			if len(report.Completed) != 17 || len(report.Interrupted) != 0 || len(report.NeverStarted) != 0 {
				return nil, errors.New("original closed unit finalized interrupted")
			}
			response = contracts.Acknowledgment{SchemaVersion: 1, Quiescent: true}
		case "/v1/receipt":
		default:
			if req.Method != "PUT" || !strings.HasPrefix(req.URL.Path, "/v1/artifacts/") {
				return nil, fmt.Errorf("unexpected recovery route %s", req.URL.Path)
			}
			p.puts++
			body, err := io.ReadAll(req.Body)
			if err != nil {
				return nil, err
			}
			if contracts.Hash(body) != strings.TrimPrefix(req.URL.Path, "/v1/artifacts/") {
				return nil, errors.New("published bytes changed")
			}
			response = contracts.Acknowledgment{SchemaVersion: 1, Published: true}
		}
		return shutdownResponse(response)
	})}}}
}

func TestNativeClosedRecoverySeventeenOriginalResultsAndArchiveReplay(t *testing.T) {
	f := newClosedRecoveryFixture(t)
	before := recoveryJournal(t, f.root, f.requests[0].AssignmentID, false)
	p := closedRecoveryPeer{t: t, f: &f}
	result, err := RecoverTerminated(context.Background(), p.config(), f.requests[0])
	if err != nil || !result.Archived || result.Completed != 17 || result.Interrupted != 0 || result.Delivered != 17 || p.budgetReads != 1 || p.candidates != 1 || p.finals != 1 {
		t.Fatal(result, err, p)
	}
	after := recoveryJournal(t, f.root, f.requests[0].AssignmentID, true)
	old, _ := json.Marshal(before.Work)
	current, _ := json.Marshal(after.Work)
	prefix, _ := json.Marshal(before.Candidates)
	retained, _ := json.Marshal(after.Candidates[:16])
	if !bytes.Equal(old, current) || !bytes.Equal(prefix, retained) || len(after.Started) != 17 {
		t.Fatal("original work/grant/candidate prefix changed")
	}
	calls := p.budgetReads + p.puts + p.finals + p.candidates
	result, err = RecoverTerminated(context.Background(), p.config(), f.requests[0])
	if err != nil || !result.Archived || p.budgetReads+p.puts+p.finals+p.candidates != calls {
		t.Fatal("archive replay used network or lost result", result, err)
	}
}

func TestNativeClosedRecoveryConsumedProofResumesBeforeFinalAndRechecksCurrentBudget(t *testing.T) {
	f := newClosedRecoveryFixture(t)
	p := closedRecoveryPeer{t: t, f: &f, failBudget: true}
	partial, err := RecoverTerminated(context.Background(), p.config(), f.requests[0])
	if err == nil || partial.RequestID == "" || p.finals != 0 || p.puts != 0 {
		t.Fatal("budget refusal finalized or copied", partial, err)
	}
	j := recoveryJournal(t, f.root, f.requests[0].AssignmentID, false)
	if j.Termination == nil || len(j.Candidates) != 16 {
		t.Fatal("proof/retained prefix lost")
	}
	// The ordinary connected restart path must not bypass the selected salvage
	// intent and finalize unit17 interrupted after this recoverable failure.
	h, openErr := openHost(hostTestConfig(f.root))
	if openErr != nil {
		t.Fatal(openErr)
	}
	reopened := h.active[f.requests[0].AssignmentID]
	reopened.cfg.Client = p.config().Client
	if err := reopened.assignment(context.Background()); err == nil || p.finals != 0 {
		t.Fatal("ordinary restart bypassed unfinished selected salvage", err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"path", "digest"} {
		changed := f.requests[0]
		if field == "path" {
			changed.ClosedManifestPath = "different.json"
		} else {
			changed.ClosedCandidateDigest = contracts.Hash([]byte("different selection"))
		}
		if _, err := RecoverTerminated(context.Background(), p.config(), changed); err == nil {
			t.Fatal("consumed recovery selection changed", field)
		}
	}
	p.failBudget = false
	original := f.budget
	f.budget.PolicyRevision++
	f.budget.Approval.Limits.SpoolBytes = 1
	if _, err := RecoverTerminated(context.Background(), p.config(), f.requests[0]); err == nil || p.finals != 0 || p.puts != 0 {
		t.Fatal("retry borrowed old higher storage ceiling", err)
	}
	f.budget = original
	f.budget.PolicyRevision += 2
	result, err := RecoverTerminated(context.Background(), p.config(), f.requests[0])
	if err != nil || !result.Archived || p.budgetReads != 3 || p.finals != 1 {
		t.Fatal("consumed proof failed to finish same original result", result, err, p)
	}
}

func TestNativeClosedRecoveryPersistedCandidateDeliveryReplayDoesNotReingest(t *testing.T) {
	f := newClosedRecoveryFixture(t)
	p := closedRecoveryPeer{t: t, f: &f, failCandidate: true}
	if _, err := RecoverTerminated(context.Background(), p.config(), f.requests[0]); err == nil {
		t.Fatal("expected candidate delivery refusal")
	}
	j := recoveryJournal(t, f.root, f.requests[0].AssignmentID, false)
	if len(j.Candidates) != 17 || p.finals != 0 {
		t.Fatal("closed candidate not retained before failed delivery")
	}
	if err := os.Remove(f.manifest); err != nil {
		t.Fatal(err)
	}
	reads := p.budgetReads
	p.failCandidate = false
	if result, err := RecoverTerminated(context.Background(), p.config(), f.requests[0]); err != nil || !result.Archived || p.budgetReads != reads {
		t.Fatal("persisted candidate needed source ingestion", result, err)
	}
}

func TestNativeClosedRecoveryRejectsWrongSelectionBeforeProofOrBlobIO(t *testing.T) {
	for _, mode := range []string{"digest", "unit", "attempt", "spec", "unadmitted", "unstarted", "symlink-manifest", "symlink-source", "hardlink-source", "source-size"} {
		t.Run(mode, func(t *testing.T) {
			f := newClosedRecoveryFixture(t)
			r := f.runners[0]
			candidate := f.candidate
			source := filepath.Join(filepath.Dir(f.manifest), "result.json")
			switch mode {
			case "digest":
				f.requests[0].ClosedCandidateDigest = contracts.Hash([]byte("wrong"))
			case "unit":
				candidate.UnitID = "another-unit"
			case "attempt":
				candidate.AttemptID = "another-attempt"
			case "spec":
				candidate.SpecDigest = contracts.Hash([]byte("another-spec"))
			case "unadmitted":
				r.j.AllocationAdmitted = false
			case "unstarted":
				r.j.Started = r.j.Started[:16]
			case "symlink-manifest", "symlink-source", "hardlink-source":
				path := source
				if mode == "symlink-manifest" {
					path = f.manifest
				}
				if err := os.Rename(path, path+".original"); err != nil {
					t.Fatal(err)
				}
				var err error
				if mode == "hardlink-source" {
					err = os.Link(path+".original", path)
				} else {
					err = os.Symlink(filepath.Base(path)+".original", path)
				}
				if err != nil {
					t.Fatal(err)
				}
			case "source-size":
				if err := os.WriteFile(source, []byte("short"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "unit" || mode == "attempt" || mode == "spec" {
				if err := durable(f.manifest, candidate); err != nil {
					t.Fatal(err)
				}
				f.requests[0].ClosedCandidateDigest, _ = contracts.Digest(candidate)
			}
			if mode == "unadmitted" || mode == "unstarted" {
				if err := durable(filepath.Join(r.cfg.Root, "journal.json"), r.j); err != nil {
					t.Fatal(err)
				}
				path, digest := f.requests[0].ClosedManifestPath, f.requests[0].ClosedCandidateDigest
				f.refreshRequests(t)
				f.requests[0].ClosedManifestPath, f.requests[0].ClosedCandidateDigest = path, digest
			}
			before := recoveryJournalBytes(t, r)
			p := closedRecoveryPeer{t: t, f: &f}
			if _, err := RecoverTerminated(context.Background(), p.config(), f.requests[0]); err == nil || p.puts != 0 || p.finals != 0 || p.budgetReads != 0 {
				t.Fatal("invalid selection reached effects", err)
			}
			if !bytes.Equal(before, recoveryJournalBytes(t, r)) {
				t.Fatal("invalid selection recorded proof")
			}
		})
	}
}

func TestNativeClosedRecoveryRejectsMetadataChangeAfterPreflightBeforeBlobIO(t *testing.T) {
	f := newClosedRecoveryFixture(t)
	p := closedRecoveryPeer{t: t, f: &f}
	p.beforeBudget = func() {
		candidate := f.candidate
		candidate.Outcome = "changed"
		if err := durable(f.manifest, candidate); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := RecoverTerminated(context.Background(), p.config(), f.requests[0]); err == nil || p.puts != 0 || p.finals != 0 {
		t.Fatal("changed decoded manifest entered publication", err)
	}
	if j := recoveryJournal(t, f.root, f.requests[0].AssignmentID, false); len(j.Candidates) != 16 {
		t.Fatal("changed candidate journaled")
	}
}

func TestNativeClosedRecoveryRejectsTerminalOwnerWithoutCopiesOrFinal(t *testing.T) {
	f := newClosedRecoveryFixture(t)
	p := closedRecoveryPeer{t: t, f: &f, terminal: true}
	if _, err := RecoverTerminated(context.Background(), p.config(), f.requests[0]); err == nil || p.budgetReads != 0 || p.puts != 0 || p.finals != 0 {
		t.Fatal("terminal owner borrowed released allocation", err)
	}
}
