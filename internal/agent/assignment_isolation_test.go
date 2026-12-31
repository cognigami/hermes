package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"hermes/internal/platform"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestAssignmentIsolationApplicationHelper(t *testing.T) {
	marker := -1
	manifestPath, output, ending := "", "", ""
	for i, arg := range os.Args {
		if arg == "--isolation-app" {
			marker = i
		}
		if i+1 < len(os.Args) {
			if arg == "--manifest" {
				manifestPath = os.Args[i+1]
			}
			if arg == "--output" {
				output = os.Args[i+1]
			}
			if arg == "--isolation-ending" {
				ending = os.Args[i+1]
			}
		}
	}
	if marker < 0 {
		return
	}
	var manifest struct {
		Assignment contracts.Assignment `json:"assignment"`
		Units      []contracts.Unit     `json:"units"`
	}
	body, err := os.ReadFile(manifestPath)
	if err != nil {
		os.Exit(2)
	}
	if json.Unmarshal(body, &manifest) != nil {
		os.Exit(2)
	}
	if manifest.Assignment.AssignmentID == "A" || manifest.Assignment.AssignmentID == "B" {
		connection, err := net.DialTimeout("tcp", os.Args[marker+1], 2*time.Second)
		if err != nil {
			os.Exit(2)
		}
		_ = connection.SetDeadline(time.Now().Add(8 * time.Second))
		if _, err = connection.Write([]byte(manifest.Assignment.AssignmentID)); err != nil {
			os.Exit(2)
		}
		var release [1]byte
		if _, err = io.ReadFull(connection, release[:]); err != nil {
			os.Exit(2)
		}
		connection.Close()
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
			if manifest.Assignment.AssignmentID == "A" && strings.HasPrefix(ending, "finished-") {
				heldEnding := strings.Contains(ending, "deadline") || strings.Contains(ending, "caller-cancel")
				if heldEnding {
					signal.Ignore(syscall.SIGTERM)
				}
				send("finished", "", "")
				if os.WriteFile(filepath.Join(output, "finished-witness"), []byte("finished"), 0600) != nil {
					os.Exit(2)
				}
				if heldEnding {
					time.Sleep(30 * time.Second)
					os.Exit(2)
				}
				os.Exit(17)
			}
			send("finished", "", "")
			os.Exit(0)
		}
		if message.Type != "execute_unit" {
			os.Exit(2)
		}
		var unit contracts.Unit
		for _, u := range manifest.Units {
			if u.UnitID == message.UnitID {
				unit = u
			}
		}
		if unit.UnitID == "" {
			os.Exit(2)
		}
		payload := []byte("independent durable prefix:" + unit.UnitID)
		if os.WriteFile(filepath.Join(output, "result.bin"), payload, 0600) != nil {
			os.Exit(2)
		}
		candidate := contracts.Candidate{SchemaVersion: 1, UnitID: unit.UnitID, SpecDigest: unit.SpecDigest, AssignmentID: manifest.Assignment.AssignmentID, AttemptID: manifest.Assignment.AssignmentID, Outcome: "complete", Files: []contracts.ResultFile{{Path: "result.bin", Artifact: contracts.Artifact{Digest: contracts.Hash(payload), Size: int64(len(payload)), MediaType: "application/octet-stream"}}}}
		body, _ = json.Marshal(candidate)
		if os.WriteFile(filepath.Join(output, "candidate.json"), body, 0600) != nil {
			os.Exit(2)
		}
		send("unit_result", unit.UnitID, "candidate.json")
		message, err = contracts.ReadMessage(reader)
		if err != nil || message.Type != "published" {
			os.Exit(2)
		}
		if manifest.Assignment.AssignmentID == "A" && !strings.HasPrefix(ending, "finished-") {
			os.Exit(17)
		} // Prefix is durably published; next unit cannot complete.
	}
}
func isolationWork(id string, budget contracts.HostBudget, two bool) contracts.Work {
	w := workFor(id)
	w.Budget = &budget
	w.Assignment.Profile = budget.Profiles[0].ID
	w.Assignment.PolicyRevision = budget.PolicyRevision
	w.Assignment.Allocation = budget.Profiles[0].Allocation
	if two {
		u := w.Units[0]
		u.UnitID += "-second"
		u.SpecDigest = contracts.Hash([]byte(u.UnitID))
		w.Units = append(w.Units, u)
		w.Package.Units = append(w.Package.Units, contracts.UnitRef{UnitID: u.UnitID, SpecDigest: u.SpecDigest})
		w.Assignment.Units = w.Package.Units
	}
	w.Assignment.PackageDigest, _ = contracts.Digest(*w.Package)
	return w
}
func TestRunIsolatesFinalAcknowledgedFailureButNotFatalSiblingOrMissingFinal(t *testing.T) {
	for _, mode := range []string{"ordinary", "finished-exit", "finished-deadline", "finished-caller-cancel", "fatal-control", "final-unacknowledged", "final-close200", "final-close500", "finished-exit-close200", "finished-deadline-close500"} {
		t.Run(mode, func(t *testing.T) {
			cfg := hostTestConfig(t.TempDir())
			cfg.HostID = "host"
			cfg.MaxConcurrent = 2
			binary, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			cfg.RuntimeArgv = []string{binary, "-test.run=^TestAssignmentIsolationApplicationHelper$", "--", "--isolation-app", listener.Addr().String(), "--isolation-ending", mode}
			budget := admissionBudget()
			finished := strings.HasPrefix(mode, "finished-")
			a, b := isolationWork("A", budget, !finished), isolationWork("B", budget, false)
			if finished && strings.Contains(mode, "deadline") {
				now := time.Now()
				a.Assignment.StopNewUnitsAt = now.Add(1500 * time.Millisecond)
				a.Assignment.TerminateAt = now.Add(2 * time.Second)
				a.Assignment.HandoffDeadline = now.Add(3 * time.Second)
			}
			var mu sync.Mutex
			polls := 0
			finals := map[string]contracts.FinalReport{}
			aFinal, bFinal := make(chan struct{}), make(chan struct{})
			controlReturned := make(chan struct{})
			var aOnce, bOnce sync.Once
			var aFinalCalls atomic.Int64
			fatal := &controllerclient.HTTPError{Status: 403, Body: "independent owned control failure"}
			cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
				switch req.URL.Path {
				case "/v1/register":
					return shutdownResponse(budget)
				case "/v1/poll":
					mu.Lock()
					polls++
					n := polls
					mu.Unlock()
					if n == 1 {
						return shutdownResponse(a)
					}
					if n == 2 {
						return shutdownResponse(b)
					}
					return shutdownResponse(contracts.Work{SchemaVersion: 1})
				case "/v1/receipt":
					return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Received: true})
				case "/v1/control/poll":
					var receipt contracts.Receipt
					if err := contracts.Decode(req.Body, &receipt); err != nil {
						return nil, err
					}
					if mode == "fatal-control" && receipt.AssignmentID == "A" {
						select {
						case <-aFinal:
							close(controlReturned)
							return nil, fatal
						case <-req.Context().Done():
							return nil, req.Context().Err()
						}
					}
					<-req.Context().Done()
					return nil, req.Context().Err()
				case "/v1/reconcile":
					return shutdownResponse(contracts.ReconcileResult{SchemaVersion: 1, State: "owned"})
				case "/v1/candidate":
					var report contracts.CandidateReport
					if err := contracts.Decode(req.Body, &report); err != nil {
						return nil, err
					}
					digest, _ := contracts.Digest(report.Candidate)
					return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, RawPublished: digest})
				case "/v1/final":
					var report contracts.FinalReport
					if err := contracts.Decode(req.Body, &report); err != nil {
						return nil, err
					}
					mu.Lock()
					finals[report.AssignmentID] = report
					mu.Unlock()
					if report.AssignmentID == "A" {
						aFinalCalls.Add(1)
						aOnce.Do(func() { close(aFinal) })
						if mode == "fatal-control" {
							<-controlReturned
						}
						if mode == "final-unacknowledged" {
							return nil, fatal
						}
						if strings.HasSuffix(mode, "close200") || strings.HasSuffix(mode, "close500") {
							response, err := shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Quiescent: true})
							if err != nil {
								return nil, err
							}
							if strings.HasSuffix(mode, "close500") {
								response.StatusCode = 500
							}
							response.Body = acquisitionCloseFailure{ReadCloser: response.Body, err: fatal}
							return response, nil
						}
					} else {
						bOnce.Do(func() { close(bFinal) })
					}
					return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Quiescent: true})
				default:
					if strings.HasPrefix(req.URL.Path, "/v1/artifacts/") {
						if _, err := io.Copy(io.Discard, req.Body); err != nil {
							return nil, err
						}
						return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Published: true})
					}
					return nil, fmt.Errorf("unexpected isolation operation %s", req.URL.Path)
				}
			})}}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- Run(ctx, cfg) }()
			joined := false
			defer func() {
				cancel()
				if !joined {
					select {
					case <-done:
					case <-time.After(3 * time.Second):
						t.Error("host did not join independent children")
					}
				}
			}()
			// A must not fail before the healthy sibling has actually started.
			// Both owned children enter a bounded barrier before ready; only A is
			// released until its completed/fatal disposition is observed below.
			_ = listener.SetDeadline(time.Now().Add(3 * time.Second))
			connections := map[byte]*net.TCPConn{}
			for len(connections) < 2 {
				peer, acceptErr := listener.AcceptTCP()
				if acceptErr != nil {
					t.Fatal("concurrent owned children did not reach startup barrier", acceptErr)
				}
				defer peer.Close()
				_ = peer.SetReadDeadline(time.Now().Add(3 * time.Second))
				var id [1]byte
				if _, err = io.ReadFull(peer, id[:]); err != nil {
					t.Fatal(err)
				}
				if (id[0] != 'A' && id[0] != 'B') || connections[id[0]] != nil {
					t.Fatal("invalid/duplicate owned startup identity")
				}
				connections[id[0]] = peer
			}
			connection := connections['B']
			if _, err = connections['A'].Write([]byte{1}); err != nil {
				t.Fatal("could not release owned A after B startup", err)
			}
			connections['A'].Close()
			if mode == "finished-caller-cancel" {
				deadline := time.NewTimer(3 * time.Second)
				defer deadline.Stop()
				tick := time.NewTicker(time.Millisecond)
				defer tick.Stop()
				for {
					body, readErr := os.ReadFile(filepath.Join(cfg.Root, "active", contracts.Hash([]byte("A")), "work", "output", "finished-witness"))
					if readErr == nil && string(body) == "finished" {
						break
					}
					select {
					case err = <-done:
						joined = true
						t.Fatal("host exited before caller cancellation", err)
					case <-deadline.C:
						t.Fatal("A never reached finished before caller cancellation")
					case <-tick.C:
					}
				}
				cancel()
				select {
				case err = <-done:
					joined = true
				case <-time.After(3 * time.Second):
					t.Fatal("original caller cancellation did not stop/join host")
				}
				if !errors.Is(err, context.Canceled) || completedAssignment(err) {
					t.Fatal("caller cancellation became assignment-local or lost its cause", err)
				}
				mu.Lock()
				bf := finals["B"]
				mu.Unlock()
				if len(bf.Completed) != 0 {
					t.Fatal("caller cancellation falsely completed held B")
				}
				return
			}
			select {
			case <-aFinal:
			case err = <-done:
				joined = true
				t.Fatal("host failed before A final", err)
			case <-time.After(3 * time.Second):
				body, _ := os.ReadFile(filepath.Join(cfg.Root, "active", contracts.Hash([]byte("A")), "journal.json"))
				t.Fatalf("A final stalled; retained journal: %s", body)
			}
			if mode != "ordinary" && mode != "finished-exit" && mode != "finished-deadline" {
				select {
				case err = <-done:
					joined = true
				case <-time.After(3 * time.Second):
					t.Fatal("unacknowledged final/fatal sibling did not stop host")
				}
				if !errors.Is(err, fatal) || aFinalCalls.Load() != 1 || completedAssignment(err) {
					t.Fatal("independent fatal cause hidden/retried by ordinary application completion", err)
				}
				if strings.HasSuffix(mode, "close200") || strings.HasSuffix(mode, "close500") {
					h, openErr := openHost(cfg)
					if openErr != nil {
						t.Fatal(openErr)
					}
					r := h.active["A"]
					if r == nil || r.j.FinalSent {
						h.Close()
						t.Fatal("close-failed final was falsely acknowledged locally")
					}
					h.Close()
				}
				mu.Lock()
				bf := finals["B"]
				mu.Unlock()
				if len(bf.Completed) != 0 {
					t.Fatal("B was falsely completed after host fatal interruption")
				}
				return
			}
			// A must actually retire without canceling the still-running healthy B.
			var archived journal
			deadline := time.NewTimer(3 * time.Second)
			defer deadline.Stop()
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			archive := filepath.Join(cfg.Root, "completed", contracts.Hash([]byte("A")), "journal.json")
			for {
				body, readErr := os.ReadFile(archive)
				if readErr == nil {
					if err = json.Unmarshal(body, &archived); err != nil {
						t.Fatal(err)
					}
					break
				}
				select {
				case err = <-done:
					joined = true
					t.Fatal("ordinary completed A aborted host/B", err)
				case <-deadline.C:
					t.Fatal("ordinary failure was not durably retired")
				case <-tick.C:
				}
			}
			wantReason := "exit status 17"
			if mode == "finished-deadline" {
				wantReason = "assignment deadline/cancellation"
			}
			if !archived.FinalSent || !archived.Quiescent || archived.Uncertain || archived.Delivered != 1 || len(archived.Candidates) != 1 || !strings.Contains(archived.OperationalReason, wantReason) {
				t.Fatal("acknowledged ordinary failure lost prefix/cause/quiescence")
			}
			if finished {
				body, readErr := os.ReadFile(filepath.Join(cfg.Root, "completed", contracts.Hash([]byte("A")), "work", "output", "finished-witness"))
				if readErr != nil || string(body) != "finished" {
					t.Fatal("actual completed protocol boundary was not reached", readErr)
				}
			}
			if _, err = connection.Write([]byte{1}); err != nil {
				t.Fatal("B was interrupted by A failure", err)
			}
			shutdownAwait(t, bFinal)
			cancel()
			select {
			case err = <-done:
				joined = true
			case <-time.After(3 * time.Second):
				t.Fatal("healthy host did not join shutdown")
			}
			if !platform.IsPureCancellation(err) {
				t.Fatal("assignment-local failure escaped healthy host", err)
			}
			mu.Lock()
			af, bf := finals["A"], finals["B"]
			mu.Unlock()
			wantInterrupted := 1
			if finished {
				wantInterrupted = 0
			}
			if len(af.Completed) != 1 || len(af.Interrupted) != wantInterrupted || len(bf.Completed) != 1 || len(bf.Interrupted) != 0 || bf.OperationalReason != "" {
				t.Fatal("A/B final partitions were conflated")
			}
		})
	}
}
