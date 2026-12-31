package agent

import (
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// This is the existing real-leaf protocol fixture, configured through literal
// child argv rather than inheriting parent environment or spawning descendants.
func TestNativeConnectedClockLeafHelper(t *testing.T) {
	mode, gate := "", ""
	for _, arg := range os.Args {
		if strings.HasPrefix(arg, "--native-clock-mode=") {
			mode = strings.TrimPrefix(arg, "--native-clock-mode=")
		}
		if strings.HasPrefix(arg, "--native-clock-gate=") {
			gate = strings.TrimPrefix(arg, "--native-clock-gate=")
		}
	}
	if mode == "" {
		return
	}
	if err := os.Setenv("HERMES_TEST_LATE_WAIT", mode); err != nil {
		t.Fatal(err)
	}
	if gate != "" {
		if err := os.Setenv("HERMES_TEST_CLOCK_OMISSION_GATE", gate); err != nil {
			t.Fatal(err)
		}
	}
	TestLateWaitLeafHelper(t)
}
func nativeConnectedClockWork() contracts.Work {
	b := admissionBudget()
	b.AllowSyntheticBackend = true
	w := receiptForAdmission("native-clock-original", b).Work
	w.Assignment.StopNewUnitsAt, w.Assignment.TerminateAt, w.Assignment.HandoffDeadline = time.Time{}, time.Time{}, time.Time{}
	unit := w.Units[0]
	w.Units = nil
	w.Package.Units = nil
	for _, id := range []string{"first", "second", "third"} {
		u := unit
		u.UnitID = id
		u.SpecDigest = contracts.Hash([]byte(id))
		w.Units = append(w.Units, u)
		w.Package.Units = append(w.Package.Units, contracts.UnitRef{UnitID: id, SpecDigest: u.SpecDigest})
	}
	payload := []byte("native original immutable input")
	w.Units[0].Inputs = []contracts.Artifact{{Digest: contracts.Hash(payload), Size: int64(len(payload)), MediaType: "application/octet-stream"}}
	w.Assignment.Units = w.Package.Units
	w.Assignment.PackageDigest, _ = contracts.Digest(*w.Package)
	return w
}

type nativeConnectedClockPeer struct {
	mu       sync.Mutex
	attest   bool
	work     contracts.Work
	polled   bool
	calls    map[string]int
	controls contracts.AssignmentControl
	finals   []contracts.FinalReport
	reports  []contracts.ReconcileRequest
}

func newNativeConnectedClockPeer() *nativeConnectedClockPeer {
	return &nativeConnectedClockPeer{attest: true, work: nativeConnectedClockWork(), calls: map[string]int{}}
}
func (p *nativeConnectedClockPeer) roundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls[req.URL.Path]++
	switch req.URL.Path {
	case "/v1/register":
		var registration contracts.WorkerRegistration
		if err := json.NewDecoder(req.Body).Decode(&registration); err != nil {
			return nil, err
		}
		if registration.WorkerID != "worker" || registration.SessionID != "session" || registration.HostID != "host" {
			return nil, errors.New("changed registered native identity")
		}
		return shutdownResponse(*p.work.Budget)
	case "/v1/poll":
		if !p.polled {
			p.polled = true
			return shutdownResponse(p.work)
		}
		return shutdownResponse(contracts.Work{SchemaVersion: 1})
	case "/v1/reconcile":
		var report contracts.ReconcileRequest
		if err := json.NewDecoder(req.Body).Decode(&report); err != nil {
			return nil, err
		}
		expected, _ := contracts.Digest(*p.work.Assignment)
		if report.AssignmentDigest != expected || report.WorkerID != "worker" || report.SessionID != "session" {
			return nil, errors.New("changed original reconcile identity")
		}
		p.reports = append(p.reports, report)
		state := "owned"
		if report.Quiescent {
			state = "quiescent_pending_delivery"
		}
		return shutdownResponse(contracts.ReconcileResult{SchemaVersion: 1, State: state, NativeClockOmission: p.attest})
	case "/v1/control/poll":
		if p.controls.Revision > 0 {
			return shutdownResponse(p.controls)
		}
		return shutdownResponse(contracts.AssignmentControl{SchemaVersion: 1, AssignmentID: p.work.Assignment.AssignmentID})
	case "/v1/candidate":
		var report contracts.CandidateReport
		if err := json.NewDecoder(req.Body).Decode(&report); err != nil {
			return nil, err
		}
		digest, _ := contracts.Digest(report.Candidate)
		return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, RawPublished: digest})
	case "/v1/final":
		var final contracts.FinalReport
		if err := json.NewDecoder(req.Body).Decode(&final); err != nil {
			return nil, err
		}
		p.finals = append(p.finals, final)
		return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Quiescent: true})
	case "/v1/receipt", "/v1/control/ack", "/v1/resource-stop":
		return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Received: true})
	default:
		if req.Method == "GET" && strings.HasPrefix(req.URL.Path, "/v1/artifacts/") {
			payload := []byte("native original immutable input")
			if !p.attest || len(p.reports) == 0 || req.URL.Path != "/v1/artifacts/"+contracts.Hash(payload) {
				return nil, errors.New("input fetch preceded original native attestation")
			}
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(string(payload))), Header: make(http.Header)}, nil
		}
		if req.Method == "PUT" && strings.HasPrefix(req.URL.Path, "/v1/artifacts/") {
			payload, err := io.ReadAll(req.Body)
			if err != nil {
				return nil, err
			}
			if contracts.Hash(payload) != strings.TrimPrefix(req.URL.Path, "/v1/artifacts/") {
				return nil, errors.New("changed candidate payload")
			}
			return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Published: true})
		}
		return nil, errors.New("unexpected native connected operation: " + req.URL.Path)
	}
}
func (p *nativeConnectedClockPeer) client() *controllerclient.Client {
	return &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(p.roundTrip)}}
}
func nativeConnectedClockConfig(t *testing.T, root, mode, gate string) Config {
	t.Helper()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return Config{Root: root, WorkerID: "worker", SessionID: "session", HostID: "host", Runtime: "synthetic-v1", Profile: "small", RuntimeArgv: []string{binary, "-test.run=^TestNativeConnectedClockLeafHelper$", "--", "--native-clock-mode=" + mode, "--native-clock-gate=" + gate}, MaxArtifactBytes: 1 << 20, MaxConcurrent: 1}
}
func nativeConnectedClockFixture(t *testing.T, mode string) (*host, *runner, *nativeConnectedClockPeer) {
	t.Helper()
	p := newNativeConnectedClockPeer()
	cfg := nativeConnectedClockConfig(t, t.TempDir(), mode, "")
	cfg.Client = p.client()
	h, err := openHost(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	r, err := h.receive(p.work)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.reportReconciliation(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err = h.initializeLocalSpool(); err != nil {
		t.Fatal(err)
	}
	if err = h.installBudget(*p.work.Budget); err != nil {
		t.Fatal(err)
	}
	r.admission.observe = func(string) (contracts.HostObservation, error) {
		return contracts.HostObservation{Resources: p.work.Budget.Approval.Limits, AvailableSpoolBytes: 64 << 20, HardTreeMemory: "unknown"}, nil
	}
	if omitted, err := r.executionClocksOmitted(); err != nil || !omitted {
		t.Fatal("qualified native fixture lacks authority", omitted, err)
	}
	return h, r, p
}

func TestNativeConnectedOmissionSurvivesQueueAndRealPreparation(t *testing.T) {
	_, r, _ := nativeConnectedClockFixture(t, "clean")
	gate := filepath.Join(r.cfg.Root, "native-preparation-release")
	r.cfg.RuntimeArgv = append(r.cfg.RuntimeArgv, "--native-clock-gate="+gate)
	// Admission is registered, but another original reservation temporarily fills CPU.
	other := r.admission.entries[r.j.Work.Assignment.AssignmentID]
	other.allocation.Resources.CPUMilli = 3000
	r.admission.entries["queued-other"] = other
	r.j.ReceiptWall, r.lastWall = time.Now().Add(48*time.Hour), time.Now().Add(72*time.Hour)
	natural, cancelNatural, err := r.executionContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer cancelNatural()
	if _, deadline := natural.Deadline(); deadline {
		t.Fatal("native omission acquired implicit execution deadline")
	}
	var signals, waits atomic.Int64
	r.testSignal = func(p *os.Process, s os.Signal) error { signals.Add(1); return p.Signal(s) }
	r.testWait = func(cmd *exec.Cmd) error { waits.Add(1); return cmd.Wait() }
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.assignment(ctx) }()
	select {
	case err := <-done:
		t.Fatal("queued omitted owner expired", err)
	case <-time.After(150 * time.Millisecond):
	}
	r.mu.Lock()
	started := r.j.ProcessStarted
	r.mu.Unlock()
	if started {
		t.Fatal("queue bypassed")
	}
	r.admission.remove("queued-other")
	waitForOwnedFixtureFile(t, gate+".entered")
	select {
	case err := <-done:
		t.Fatal("real native preparation expired", err)
	case <-time.After(150 * time.Millisecond):
	}
	if err = os.WriteFile(gate, []byte("release"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil || !r.j.Quiescent || r.j.Uncertain || !r.j.FinalSent || len(r.j.Started) != 3 || len(r.j.Candidates) != 3 || signals.Load() != 0 || waits.Load() != 1 {
		t.Fatal("native omission changed natural protocol", err, r.j, signals.Load(), waits.Load())
	}
}

func TestNativeConnectedOmissionNormalRunUsesRegisteredTLSPath(t *testing.T) {
	p := newNativeConnectedClockPeer()
	root := t.TempDir()
	gate := filepath.Join(root, "real-preparation-release")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		response, err := p.roundTrip(req)
		if err != nil {
			http.Error(w, "synthetic request rejected", http.StatusBadRequest)
			return
		}
		defer response.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(response.StatusCode)
		io.Copy(w, response.Body)
	}))
	defer server.Close()
	cfg := nativeConnectedClockConfig(t, root, "clean", gate)
	cfg.Client = &controllerclient.Client{URL: server.URL, HTTP: server.Client()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	waitForOwnedFixtureFile(t, gate+".entered")
	active := filepath.Join(root, "active", contracts.Hash([]byte(p.work.Assignment.AssignmentID)))
	b, err := os.ReadFile(filepath.Join(active, "journal.json"))
	if err != nil {
		t.Fatal(err)
	}
	var j journal
	if err = json.Unmarshal(b, &j); err != nil {
		t.Fatal(err)
	}
	expected, _ := contracts.Digest(*p.work.Assignment)
	if j.NativeClockAssignmentDigest != expected || !j.ProcessStarted || len(j.Started) != 0 {
		t.Fatal("real child preceded positive persisted attestation", j)
	}
	input := p.work.Units[0].Inputs[0]
	if bytes, err := os.ReadFile(filepath.Join(active, "work", "inputs", input.Digest)); err != nil || contracts.Hash(bytes) != input.Digest {
		t.Fatal("normal native input acquisition/staging failed", err)
	}
	p.mu.Lock()
	registered, reconciled := p.calls["/v1/register"], len(p.reports)
	p.mu.Unlock()
	if registered != 1 || reconciled == 0 {
		t.Fatal("normal native registration/reconciliation bypassed")
	}
	select {
	case err := <-done:
		t.Fatal("normal connected native preparation expired", err)
	case <-time.After(150 * time.Millisecond):
	}
	if err = os.WriteFile(gate, []byte("release"), 0600); err != nil {
		t.Fatal(err)
	}
	waitForOwnedFixtureFile(t, filepath.Join(root, "completed", contracts.Hash([]byte(p.work.Assignment.AssignmentID)), "journal.json"))
	cancel()
	if err = <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	archived := recoveryJournal(t, root, p.work.Assignment.AssignmentID, true)
	if archived.NativeClockAssignmentDigest != expected || !archived.FinalSent || archived.Uncertain || len(archived.Candidates) != 3 {
		t.Fatal(archived)
	}
}
