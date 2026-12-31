package controller

import (
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"hermes/internal/platform"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func ScenarioTypedSyntheticResourceStopAutomaticallyGetsSufficientAllocation(t *testing.T, constructors HTTPConstructors) {
	for _, scenario := range []struct {
		name, phase  string
		closeFailure bool
	}{{"prepare", "prepare", false}, {"unit", "unit", false}, {"unit-close", "unit", true}} {
		t.Run(scenario.name, func(t *testing.T) {
			phase := scenario.phase
			closeFailure := errors.New("independent synthetic FINAL response close failure")
			f := setup(t, constructors)
			ctx := context.Background()
			s := oneSubmission("resource-" + phase)
			if e := f.operator.Do(ctx, "POST", "/v1/runs", s, nil); e != nil {
				t.Fatal(e)
			}
			running, cancel := context.WithCancel(ctx)
			worker := *f.worker
			finalResponseHeld := make(chan struct{})
			var finalResponseOnce sync.Once
			if phase == "unit" {
				// Force the legal controller-FINAL-commit/local-ACK gap. The
				// controller may already be quiescent while this runner still
				// owns response consumption; cancel only in fixture teardown.
				client := *worker.HTTP
				transport := client.Transport
				client.Transport = ciRoundTrip(func(r *http.Request) (*http.Response, error) {
					completedFinal := false
					if strings.HasSuffix(r.URL.Path, "/v1/final") && r.GetBody != nil {
						body, err := r.GetBody()
						if err != nil {
							return nil, err
						}
						var report contracts.FinalReport
						decodeErr := json.NewDecoder(body).Decode(&report)
						if err = errors.Join(decodeErr, body.Close()); err != nil {
							return nil, err
						}
						completedFinal = len(report.Completed) == 1
					}
					response, err := transport.RoundTrip(r)
					if err == nil && completedFinal && response.StatusCode == http.StatusOK {
						finalResponseOnce.Do(func() { close(finalResponseHeld) })
						<-r.Context().Done()
						closeErr := response.Body.Close()
						if scenario.closeFailure {
							closeErr = errors.Join(closeErr, closeFailure)
						}
						if closeErr != nil {
							// The test transport owns this close, outside Client.send's
							// protected close wrapper. Prevent retry from replacing an
							// independent cleanup failure with wait(ctx)'s cancellation.
							return nil, errors.Join(controllerclient.ErrProtocol, r.Context().Err(), closeErr)
						}
						return nil, r.Context().Err()
					}
					return response, err
				})
				worker.HTTP = &client
			}
			done := make(chan error, 1)
			go func() {
				done <- agent.Run(running, agent.Config{Root: filepath.Join(t.TempDir(), "agent"), WorkerID: "local", SessionID: "resource-session", Runtime: "synthetic-v1", Profile: "synthetic-local", RuntimeArgv: []string{f.app}, Client: &worker, MaxArtifactBytes: 1 << 20, SyntheticBackend: true, SyntheticMemoryBytes: 256 << 20, SyntheticPhase: phase})
			}()
			defer func() {
				cancel()
				// Run joins polling and outstanding assignment completion. Our
				// own cancellation can therefore return several canceled leaves;
				// a mixed independent failure must still fail this fixture.
				completion := <-done
				if scenario.closeFailure {
					if !errors.Is(completion, closeFailure) || !errors.Is(completion, controllerclient.ErrProtocol) || platform.IsPureCancellation(completion) {
						t.Errorf("synthetic barrier lost independent close failure: %T", completion)
					}
				} else if completion != nil && !platform.IsPureCancellation(completion) {
					t.Error(completion)
				}
			}()
			await(t, func() bool {
				status, e := f.c.Status(ctx, s.RunID)
				if e != nil || status.Accepted != 1 || !status.Quiescent {
					return false
				}
				if phase == "unit" {
					select {
					case <-finalResponseHeld:
					default:
						return false
					}
				}
				return true
			})
			rows, e := f.c.db.Query("SELECT manifest FROM assignments ORDER BY rowid")
			if e != nil {
				t.Fatal(e)
			}
			var assignments []contracts.Assignment
			for rows.Next() {
				var b []byte
				if e = rows.Scan(&b); e != nil {
					t.Fatal(e)
				}
				var a contracts.Assignment
				if e = json.Unmarshal(b, &a); e != nil {
					t.Fatal(e)
				}
				assignments = append(assignments, a)
			}
			e = rows.Err()
			rows.Close()
			if e != nil {
				t.Fatal(e)
			}
			if len(assignments) != 2 {
				t.Fatal("not exactly one automatic escalation", len(assignments))
			}
			first, next := assignments[0], assignments[1]
			if first.Allocation.Resources.MemoryBytes != 64<<20 || next.Allocation.Resources.MemoryBytes != 256<<20 || !next.Allocation.Exclusive || first.Units[0] != next.Units[0] {
				t.Fatal("retry mutated science or did not grant larger sufficient resources", first, next)
			}
			var attempts, floor int64
			if e = f.c.db.QueryRow("SELECT attempts FROM unit_attempts WHERE run_id=? AND unit_id=?", s.RunID, s.Units[0].UnitID).Scan(&attempts); e != nil {
				t.Fatal(e)
			}
			if e = f.c.db.QueryRow("SELECT memory_floor FROM resource_failures WHERE run_id=? AND unit_id=?", s.RunID, s.Units[0].UnitID).Scan(&floor); e != nil {
				t.Fatal(e)
			}
			if attempts != 2 || floor != 64<<20 {
				t.Fatal("preparation failure refunded or inadequate floor lost", attempts, floor)
			}
		})
	}
}
func ScenarioApplicationFailureTextCannotAuthorizeResourceRetry(t *testing.T, constructors HTTPConstructors) {
	f := setup(t, constructors)
	s := oneSubmission("no-resource-inference")
	ctx := context.Background()
	if e := f.operator.Do(ctx, "POST", "/v1/runs", s, nil); e != nil {
		t.Fatal(e)
	}
	var work contracts.Work
	if e := f.worker.Do(ctx, "POST", "/v1/poll", contracts.PollRequest{SchemaVersion: 1, RequestID: "poll", WorkerID: "local", SessionID: "session"}, &work); e != nil {
		t.Fatal(e)
	}
	a := work.Assignment
	digest, _ := contracts.Digest(a.Allocation)
	event := contracts.ResourceStop{Receipt: contracts.Receipt{SchemaVersion: 1, RequestID: "stop", WorkerID: a.WorkerID, SessionID: a.SessionID, AssignmentID: a.AssignmentID}, AllocationDigest: digest, Phase: "unit", UnitID: a.Units[0].UnitID, GrantIndex: 1, Kind: "memory_limit", Source: "application_exit", EvidenceReference: "OOM in stdout / exit137", KnownInadequateLimit: a.Allocation.Resources.MemoryBytes}
	if e := f.worker.Do(ctx, "POST", "/v1/resource-stop", event, nil); e == nil {
		t.Fatal("application text became infrastructure evidence")
	}
	event.RequestID = "unqualified-native"
	event.Source = "qualified_backend_event"
	if e := f.worker.Do(ctx, "POST", "/v1/resource-stop", event, nil); e == nil {
		t.Fatal("unknown native memory enforcement qualified")
	}
	var count int
	if e := f.c.db.QueryRow("SELECT count(*) FROM resource_failures").Scan(&count); e != nil || count != 0 {
		t.Fatal(count, e)
	}
}
