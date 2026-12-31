package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"hermes/internal/platform"
	"hermes/testdata/synthetic"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type demandNativeEvent struct{ AssignmentID, UnitID string }

// Real native application protocol. The per-unit TCP boundary holds only the
// supplied test computation; '?'/'!' proves a particular held leaf is alive.
func TestDemandNativeApplicationHelper(t *testing.T) {
	marker := -1
	manifestPath, output := "", ""
	for i, arg := range os.Args {
		if arg == "--demand-native-app" {
			marker = i
		}
		if i+1 < len(os.Args) {
			if arg == "--manifest" {
				manifestPath = os.Args[i+1]
			}
			if arg == "--output" {
				output = os.Args[i+1]
			}
		}
	}
	if marker < 0 {
		return
	}
	if marker+1 >= len(os.Args) {
		os.Exit(2)
	}
	var manifest struct {
		Assignment contracts.Assignment
		Units      []contracts.Unit
	}
	body, err := os.ReadFile(manifestPath)
	if err != nil || json.Unmarshal(body, &manifest) != nil {
		os.Exit(2)
	}
	send := func(kind, unit, path string) {
		if contracts.WriteMessage(os.Stdout, contracts.Message{SchemaVersion: 1, Type: kind, UnitID: unit, ManifestPath: path}) != nil {
			os.Exit(2)
		}
	}
	send("ready", "", "")
	reader := contracts.MessageReader(os.Stdin)
	for {
		message, err := contracts.ReadMessage(reader)
		if err != nil {
			os.Exit(2)
		}
		if message.Type == "finish" {
			send("finished", "", "")
			os.Exit(0)
		}
		if message.Type != "execute_unit" {
			os.Exit(2)
		}
		var unit contracts.Unit
		for _, definition := range manifest.Units {
			if definition.UnitID == message.UnitID {
				unit = definition
			}
		}
		if unit.UnitID == "" {
			os.Exit(2)
		}
		if unit.UnitID != "dependent" {
			connection, err := net.DialTimeout("tcp", os.Args[marker+1], 2*time.Second)
			if err != nil {
				os.Exit(2)
			}
			_ = connection.SetDeadline(time.Now().Add(25 * time.Second))
			if json.NewEncoder(connection).Encode(demandNativeEvent{manifest.Assignment.AssignmentID, unit.UnitID}) != nil {
				os.Exit(2)
			}
			for {
				var command [1]byte
				if _, err = io.ReadFull(connection, command[:]); err != nil {
					os.Exit(2)
				}
				if command[0] == 'R' {
					break
				}
				if command[0] != '?' {
					os.Exit(2)
				}
				if _, err = connection.Write([]byte{'!'}); err != nil {
					os.Exit(2)
				}
			}
			connection.Close()
		}
		result := synthetic.Result{UnitID: unit.UnitID, SpecDigest: unit.SpecDigest, Value: synthetic.Expected(unit.UnitID, unit.SpecDigest)}
		data, _ := json.Marshal(result)
		name := contracts.Hash([]byte(unit.UnitID)) + ".json"
		if os.WriteFile(filepath.Join(output, name), data, 0600) != nil {
			os.Exit(2)
		}
		candidate := contracts.Candidate{SchemaVersion: 1, AssignmentID: manifest.Assignment.AssignmentID, AttemptID: manifest.Assignment.AssignmentID, UnitID: unit.UnitID, SpecDigest: unit.SpecDigest, Outcome: "complete", Files: []contracts.ResultFile{{Path: name, Artifact: contracts.Artifact{Digest: contracts.Hash(data), Size: int64(len(data)), MediaType: "application/json"}}}}
		data, _ = json.Marshal(candidate)
		candidatePath := contracts.Hash([]byte(unit.UnitID)) + ".manifest.json"
		if os.WriteFile(filepath.Join(output, candidatePath), data, 0600) != nil {
			os.Exit(2)
		}
		send("unit_result", unit.UnitID, candidatePath)
		message, err = contracts.ReadMessage(reader)
		if err != nil || message.Type != "published" || message.UnitID != unit.UnitID {
			os.Exit(2)
		}
	}
}

// CPU A is an inert supplied-input/local-TLS provider fixture, NEVER a running
// cloud/native application. D and independent healthy E are real native leaves.
func demandNativeFixture(t *testing.T, constructors HTTPConstructors, mixed bool) (*Controller, fcxTransport, *cmFixture) {
	t.Helper()
	ctx := context.Background()
	policy := fixtureResourcePolicy([]string{"local"})
	policy.Hosts = append(policy.Hosts, contracts.HostApproval{HostID: "cpu-budget", Limits: contracts.ResourceVector{CPUMilli: 800, MemoryBytes: 512 << 20, SpoolBytes: 64 << 20}, Baseline: contracts.ResourceVector{CPUMilli: 125, MemoryBytes: 64 << 20, SpoolBytes: 8 << 20}, MaxAssignments: 4})
	cfg := ingressConfig(t, filepath.Join(t.TempDir(), "controller"), policy)
	cfg.MaxConcurrent = 2
	cfg.StopAfter = 15 * time.Second
	cfg.TerminateAfter = 20 * time.Second
	cfg.HandoffAfter = 25 * time.Second
	validatorControl := t.TempDir()
	if err := os.WriteFile(filepath.Join(validatorControl, "mode"), []byte("valid"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg.ValidatorArgv = []string{cfg.ValidatorArgv[0], "-test.run=^TestPerryValidatorProcess$", "--", validatorControl}
	c := ingressOpen(t, cfg)
	wire := fcxWire(t, constructors, c, "local")
	profile := contracts.KaggleCPUProfile{SchemaVersion: 1, ID: "demand-cpu", Revision: 1, Capacity: contracts.ResourceVector{CPUMilli: 4000, MemoryBytes: 2 << 30, SpoolBytes: 256 << 20}, MaxSessionSeconds: 3600, GOARCH: "amd64", ISABaseline: "v1"}
	inert := []byte("inert supplied Linux runtime; never executed in native demand test")
	artifact := contracts.Artifact{Digest: contracts.Hash(inert), Size: int64(len(inert)), MediaType: "application/octet-stream"}
	if err := c.PublishArtifact(ctx, artifact.Digest, artifact.Size, "", bytes.NewReader(inert)); err != nil {
		t.Fatal(err)
	}
	runtime := contracts.FiniteRuntimeRef{Runtime: cfg.Runtime, GOOS: "linux", GOARCH: "amd64", ISABaseline: "v1", Executable: artifact}
	if err := c.ConfigureKaggleCPUPlanning(ctx, profile, "cpu-budget", []contracts.FiniteRuntimeRef{runtime}); err != nil {
		t.Fatal(err)
	}
	submission := contracts.Submission{SchemaVersion: 1, RequestID: "demand-graph", RunID: "demand-graph"}
	inputs := []string{"x"}
	if mixed {
		inputs = append(inputs, "needed")
	}
	first := contracts.Package{SchemaVersion: 1, PackageID: "inputs"}
	for _, id := range inputs {
		unit := contracts.Unit{SchemaVersion: 1, UnitID: id, SpecDigest: contracts.Hash([]byte(id)), Runtime: cfg.Runtime, Validator: cfg.Validator, Operation: "synthetic-v1"}
		submission.Units = append(submission.Units, unit)
		first.Units = append(first.Units, contracts.UnitRef{UnitID: id, SpecDigest: unit.SpecDigest})
	}
	dependent := contracts.Unit{SchemaVersion: 1, UnitID: "dependent", SpecDigest: contracts.Hash([]byte("dependent")), Runtime: cfg.Runtime, Validator: cfg.Validator, Operation: "synthetic-v1", Dependencies: inputs}
	submission.Units = append(submission.Units, dependent)
	submission.Packages = []contracts.Package{first, {SchemaVersion: 1, PackageID: "dependent", Units: []contracts.UnitRef{{UnitID: dependent.UnitID, SpecDigest: dependent.SpecDigest}}}}
	if err := wire.operator.Do(ctx, "POST", "/v1/runs", submission, nil); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	request := KaggleCPUPlanRequest{SchemaVersion: 1, RequestID: "demand-cpu-plan", BundleID: "demand-cpu-bundle", MemberLimit: 1, StopNewUnitsAt: now.Add(30 * time.Second), TerminateAt: now.Add(45 * time.Second), HandoffDeadline: now.Add(time.Minute)}
	owner, err := c.CreateKaggleCPUSession(ctx, ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, request)
	if err != nil {
		t.Fatal(err)
	}
	env, err := c.FiniteBundle(ctx, owner.BundleID)
	if err != nil || len(env.Bundle.Members) != 1 || len(env.Bundle.Members[0].Work.Units) != len(inputs) {
		t.Fatal("CPU seal did not select only original dependency inputs", err)
	}
	plan := kaggle.StagePlan{Key: owner.StageKey, Bundle: env, WorkersPerSession: 1}
	profileDigest, _ := contracts.Digest(profile)
	input := kaggle.ProvisionedCPUInput{Ref: kaggle.Ref{Owner: "inputs", Slug: "qualified-private", Version: 3, Private: true}, BundleDigest: env.BundleDigest, ProfileDigest: profileDigest, Inventory: env.Bundle.Blobs}
	source, err := kaggle.GenerateNotebook(plan, kaggle.TrustedBootstrapSpec{Input: input, SubmissionKey: owner.SubmissionKey, InputRoot: "/input", AgentPath: "/input/agent", AgentArtifact: artifact, AgentVersion: "fixture", Runtimes: []agent.FiniteRuntimeBinding{{Reference: runtime, Argv: []string{"/input/runtime"}}}, PrivateRoot: "/private", SavedWorkingRoot: "/working", PublicationRoot: "/working/compact", MetadataDirectory: "/metadata", DeploymentBudgetBytes: 1 << 20, MaxArtifactBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	fixed := &fcFixture{c: c, cfg: cfg, profile: profile, runtime: runtime, request: request}
	cpu := &cmFixture{f: fixed, owner: owner, env: env, plan: plan, input: input, source: source, files: map[string][]byte{}}
	cpu.correlate.Store(1)
	cpu.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		status := strings.HasSuffix(r.URL.Path, "/GetKernelSessionStatus")
		listing := strings.HasSuffix(r.URL.Path, "/ListKernelSessionOutput")
		if status || listing {
			var request struct{ UserName, KernelSlug, VersionLabel string }
			if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer fake-managed-test" || json.NewDecoder(r.Body).Decode(&request) != nil || request.UserName != "owner" || request.KernelSlug != "private-managed" || request.VersionLabel != "v7" {
				http.Error(w, "wrong exact local execution binding", 403)
				return
			}
			if status {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "RUNNING"})
				return
			}
			w.Header().Set("Retry-After", "1")
			http.Error(w, "local exact collection429", 429)
			return
		}
		cpu.serve(w, r)
	}))
	t.Cleanup(cpu.server.Close)
	// Honor persisted real NextDue. No msDue/SQL phase, ownership or clock edits.
	for steps := 0; steps < 8; steps++ {
		current, err := c.ManagedSession(ctx, owner.ID)
		if err != nil {
			t.Fatal(err)
		}
		if delay := time.Until(current.NextDue); delay > 0 {
			timer := time.NewTimer(delay)
			<-timer.C
		}
		current, err = c.AdvanceKaggleCPUSession(ctx, cpu.setup, c.CollectManagedOutputs)
		if cleanCollection429(err) {
			cpu.owner = current
			break
		}
		if err != nil {
			t.Fatal("normal local CPU lifecycle failed", err)
		}
	}
	var blocks int
	if err = c.db.QueryRow("SELECT count(*) FROM managed_collection_blocks WHERE owner_id=?", owner.ID).Scan(&blocks); err != nil || blocks != len(inputs) || cpu.owner.Execution == nil || cpu.owner.PreparedSource == nil || !cpu.owner.SlotHeld || cpu.owner.ExecutionTerminal {
		t.Fatal("actual collection429 did not retain exact inaccessible A", err)
	}
	return c, wire, cpu
}

func ScenarioDemandNativeFirstValidationCancelsOnlyRedundantAssignment(t *testing.T, constructors HTTPConstructors) {
	for _, mode := range []string{"A-first", "D-first", "mixed-needed"} {
		t.Run(mode, func(t *testing.T) {
			c, wire, cpu := demandNativeFixture(t, constructors, mode == "mixed-needed")
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			t.Cleanup(cancel)
			listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { listener.Close() })
			binary, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			nativeRoot := filepath.Join(t.TempDir(), "native")
			running, stop := context.WithCancel(ctx)
			operation := r9Start(func() error {
				return agent.Run(running, agent.Config{Root: nativeRoot, WorkerID: "local", SessionID: "demand-native", HostID: "local", Runtime: "synthetic-v1", Profile: "synthetic-local", RuntimeArgv: []string{binary, "-test.run=^TestDemandNativeApplicationHelper$", "--", "--demand-native-app", listener.Addr().String()}, Client: wire.generatedWorker, MaxArtifactBytes: 1 << 20, MaxConcurrent: 2, ShutdownGrace: 50 * time.Millisecond})
			})
			connections := []*net.TCPConn{}
			t.Cleanup(func() {
				stop()
				if err := operation.wait(t); err != nil && !platform.IsPureCancellation(err) {
					t.Error("native agent stopped on independent fixture work", err)
				}
				for _, connection := range connections {
					connection.Close()
				}
			})
			accept := func(want string) (*net.TCPConn, demandNativeEvent) {
				t.Helper()
				_ = listener.SetDeadline(time.Now().Add(4 * time.Second))
				connection, err := listener.AcceptTCP()
				if err != nil {
					t.Fatal("real native leaf did not reach unit barrier", err)
				}
				connections = append(connections, connection)
				_ = connection.SetDeadline(time.Now().Add(20 * time.Second))
				var event demandNativeEvent
				if err = json.NewDecoder(connection).Decode(&event); err != nil || event.UnitID != want {
					t.Fatal("unexpected real unit execution", event, err)
				}
				return connection, event
			}
			probe := func(connection *net.TCPConn) {
				t.Helper()
				if _, err := connection.Write([]byte{'?'}); err != nil {
					t.Fatal("healthy native leaf disappeared", err)
				}
				var reply [1]byte
				if _, err := io.ReadFull(connection, reply[:]); err != nil || reply[0] != '!' {
					t.Fatal("held native leaf is not alive", err)
				}
			}
			release := func(connection *net.TCPConn) {
				t.Helper()
				if _, err := connection.Write([]byte{'R'}); err != nil {
					t.Fatal(err)
				}
			}
			dConnection, d := accept("x")
			original := cpu.env.Bundle.Members[0]
			crOwned(t, c, "demand-graph", "x", 2)
			ownership, err := c.UnitStatus(ctx, "demand-graph", "x")
			if err != nil || len(ownership.Owners) != 2 {
				t.Fatal("public metadata did not preserve both outstanding attempts", err)
			}
			seenOwners := map[string]bool{}
			for _, owner := range ownership.Owners {
				seenOwners[owner.AssignmentID] = true
			}
			if !seenOwners[d.AssignmentID] || !seenOwners[original.Work.Assignment.AssignmentID] {
				t.Fatal("public ownership does not bind exact A and D")
			}
			var witness int
			if err = c.db.QueryRow("SELECT count(*) FROM demand_replacements WHERE assignment_id=? AND run_id='demand-graph' AND unit_id='x'", d.AssignmentID).Scan(&witness); err != nil || witness != 1 {
				t.Fatal("native D was not issued by authentic blocked-demand policy", err)
			}
			healthy := oneSubmission("healthy")
			healthy.Units[0].UnitID = "healthy"
			healthy.Units[0].SpecDigest = contracts.Hash([]byte("healthy"))
			healthy.Packages[0].Units = []contracts.UnitRef{{UnitID: "healthy", SpecDigest: healthy.Units[0].SpecDigest}}
			if err = wire.operator.Do(ctx, "POST", "/v1/runs", healthy, nil); err != nil {
				t.Fatal(err)
			}
			eConnection, e := accept("healthy")
			probe(eConnection)
			held := func(id string, want int) {
				t.Helper()
				var count int
				if err := c.db.QueryRow(`SELECT count(*) FROM allocation_reservations r JOIN assignments a ON a.id=r.assignment_id WHERE a.id=? AND a.final IS NULL AND NOT EXISTS(SELECT 1 FROM terminal_evidence t WHERE t.assignment_id=a.id)`, id).Scan(&count); err != nil || count != want {
					t.Fatal("original allocation lost before actual final/terminal evidence", count, want, err)
				}
			}
			held(original.Work.Assignment.AssignmentID, 1)
			held(d.AssignmentID, 1)
			held(e.AssignmentID, 1)
			for _, host := range []string{"local", cpu.env.Bundle.HostID} {
				status, err := c.ResourceStatus(ctx, host)
				minimum := int64(250)
				if host == "local" {
					minimum = 500
				}
				if err != nil || status.KnownReserved.CPUMilli < minimum {
					t.Fatal("public metadata did not retain simultaneous approved A/D/E resource charges", err)
				}
			}
			rights := map[string][]byte{}
			for _, id := range []string{original.Work.Assignment.AssignmentID, d.AssignmentID, e.AssignmentID} {
				var manifest []byte
				if err = c.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", id).Scan(&manifest); err != nil {
					t.Fatal(err)
				}
				rights[id] = manifest
			}
			control := func() contracts.AssignmentControl {
				t.Helper()
				var out contracts.AssignmentControl
				r := contracts.Receipt{SchemaVersion: 1, RequestID: "inspect-d", AssignmentID: d.AssignmentID, WorkerID: "local", SessionID: "demand-native"}
				if err := wire.generatedWorker.Do(ctx, "POST", "/v1/control/poll", r, &out); err != nil {
					t.Fatal(err)
				}
				return out
			}
			noDrain := func() {
				t.Helper()
				if out := control(); out.Revision != 0 || out.Action != "" {
					t.Fatal("needed/pending work was canceled", out)
				}
			}
			accepted := func(run, unit string) bool {
				status, err := c.UnitStatus(ctx, run, unit)
				return err == nil && status.AcceptedCandidate != ""
			}
			waitFinal := func(id string) {
				t.Helper()
				await(t, func() bool {
					var final []byte
					return c.db.QueryRow("SELECT final FROM assignments WHERE id=?", id).Scan(&final) == nil && final != nil
				})
				held(id, 0)
			}
			if mode == "D-first" {
				release(dConnection)
				await(t, func() bool {
					var n int
					_ = c.db.QueryRow("SELECT count(*) FROM candidates WHERE assignment_id=?", d.AssignmentID).Scan(&n)
					return n == 1
				})
				if accepted("demand-graph", "x") {
					t.Fatal("candidate arrival became scientific acceptance")
				}
				if err = c.ProjectOperatorCancellationActions(ctx); err != nil {
					t.Fatal(err)
				}
				path, _ := c.OperatorActionsPath()
				if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("raw D arrival created cancellation request")
				}
				if err = c.validateNext(ctx); err != nil || !accepted("demand-graph", "x") {
					t.Fatal("real native D validation failed", err)
				}
				if err = c.ProjectOperatorCancellationActions(ctx); err != nil {
					t.Fatal(err)
				}
				actions := operatorReadActions(t, path)
				if len(actions.Actions) != 1 || actions.Actions[0].Kind != "manual_cancel_execution" || actions.Actions[0].OwnerID != cpu.owner.ID || actions.Actions[0].ExecutionVersion != cpu.owner.Execution.Version || actions.Actions[0].BundleDigest != cpu.owner.BundleDigest || actions.Actions[0].PreparedSourceDigest != cpu.owner.PreparedSource.Digest || actions.Actions[0].ExecutionOwner != cpu.owner.Execution.Owner || actions.Actions[0].ExecutionSlug != cpu.owner.Execution.Slug || actions.Actions[0].HumanState != "outstanding" {
					t.Fatal("validated native D did not project exact CPU A cancellation")
				}
				waitFinal(d.AssignmentID)
				held(original.Work.Assignment.AssignmentID, 1)
				crOwned(t, c, "demand-graph", "x", 1)
				probe(eConnection)
			} else {
				crPublish(t, c, cpu.env, original, 0)
				noDrain()
				probe(dConnection)
				if err = c.validateNext(ctx); err != nil || !accepted("demand-graph", "x") {
					t.Fatal("real supplied A candidate validation failed", err)
				}
				if mode == "mixed-needed" {
					noDrain()
					probe(dConnection)
					release(dConnection)
					next, event := accept("needed")
					if event.AssignmentID != d.AssignmentID {
						t.Fatal("needed member moved to a different assignment")
					}
					dConnection = next
					await(t, func() bool {
						var n int
						_ = c.db.QueryRow("SELECT count(*) FROM candidates WHERE assignment_id=?", d.AssignmentID).Scan(&n)
						return n == 1
					})
					if err = c.validateNext(ctx); err != nil {
						t.Fatal("native duplicate validation failed", err)
					}
					noDrain()
					crPublish(t, c, cpu.env, original, 1)
					noDrain()
					probe(dConnection)
					if err = c.validateNext(ctx); err != nil || !accepted("demand-graph", "needed") {
						t.Fatal("last needed A member did not validate", err)
					}
				}
				out := control()
				if out.Action != "drain" || out.Revision < 1 {
					t.Fatal("first validated complete frontier did not cancel native D", out)
				}
				await(t, func() bool {
					var ack int
					return c.db.QueryRow("SELECT acked FROM assignment_controls WHERE assignment_id=?", d.AssignmentID).Scan(&ack) == nil && ack >= 1
				})
				held(d.AssignmentID, 1)
				probe(dConnection)
				// A real owned leaf must close its held TCP boundary, not merely ACK a gate.
				var unexpected [1]byte
				if _, err = io.ReadFull(dConnection, unexpected[:]); err != io.EOF {
					t.Fatal("redundant native leaf did not positively exit", err)
				}
				waitFinal(d.AssignmentID)
				var acked int
				if err = c.db.QueryRow("SELECT acked FROM assignment_controls WHERE assignment_id=?", d.AssignmentID).Scan(&acked); err != nil || acked < 1 {
					t.Fatal("native cancellation lacked durable control acknowledgment", err)
				}
				// Local journal's saved FinalSent is independent of the controller receipt.
				await(t, func() bool {
					for _, base := range []string{"active", "completed"} {
						path := filepath.Join(nativeRoot, base, contracts.Hash([]byte(d.AssignmentID)), "journal.json")
						body, err := os.ReadFile(path)
						if err == nil {
							var state struct {
								Quiescent, Uncertain bool
								FinalSent            bool `json:"final_sent"`
							}
							if json.Unmarshal(body, &state) == nil && state.Quiescent && !state.Uncertain && state.FinalSent {
								return true
							}
						}
					}
					return false
				})
				probe(eConnection)
				held(original.Work.Assignment.AssignmentID, 1)
			}
			var canonicalSource string
			if err = c.db.QueryRow(`SELECT candidate.assignment_id FROM acceptances accepted JOIN candidates candidate ON candidate.digest=accepted.candidate WHERE accepted.run_id='demand-graph' AND accepted.unit_id='x'`).Scan(&canonicalSource); err != nil {
				t.Fatal(err)
			}
			expectedSource := original.Work.Assignment.AssignmentID
			if mode == "D-first" {
				expectedSource = d.AssignmentID
			}
			if canonicalSource != expectedSource {
				t.Fatal("cancellation did not follow the first genuinely validated source")
			}
			current, err := c.ManagedSession(ctx, cpu.owner.ID)
			if err != nil || !current.SlotHeld || current.ExecutionTerminal || *current.Execution != *cpu.owner.Execution {
				t.Fatal("acceptance/control rewrote original CPU execution rights", err)
			}
			for id, before := range rights {
				var after []byte
				if err = c.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", id).Scan(&after); err != nil || !bytes.Equal(before, after) {
					t.Fatal("acceptance/cancellation renewed original assignment windows/allocation", err)
				}
			}
			probe(eConnection)
			release(eConnection)
			await(t, func() bool {
				var n int
				_ = c.db.QueryRow("SELECT count(*) FROM candidates WHERE assignment_id=?", e.AssignmentID).Scan(&n)
				return n == 1
			})
			for attempts := 0; attempts < 5 && !accepted("healthy", "healthy"); attempts++ {
				if err = c.validateNext(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if !accepted("healthy", "healthy") {
				t.Fatal("independent native E was interrupted by redundant-attempt cancellation")
			}
			waitFinal(e.AssignmentID)
			// Acceptance unlocks a real dependent B. Let that already-authorized leaf
			// finish too, rather than canceling a still-starting child during teardown.
			await(t, func() bool {
				var count int
				return c.db.QueryRow("SELECT count(*) FROM assignments WHERE worker='local' AND session='demand-native' AND final IS NULL").Scan(&count) == nil && count == 0
			})
			await(t, func() bool {
				entries, err := os.ReadDir(filepath.Join(nativeRoot, "active"))
				if err != nil {
					return false
				}
				for _, entry := range entries {
					body, err := os.ReadFile(filepath.Join(nativeRoot, "active", entry.Name(), "journal.json"))
					if err != nil {
						return false
					}
					var state struct {
						Quiescent, Uncertain bool
						FinalSent            bool `json:"final_sent"`
					}
					if json.Unmarshal(body, &state) != nil || !state.Quiescent || state.Uncertain || !state.FinalSent {
						return false
					}
				}
				return true
			})
		})
	}
}
