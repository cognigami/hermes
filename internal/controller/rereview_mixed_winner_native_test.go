package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/platform"
)

// The frozen helper's [x,needed] order is logical [y,x]: D publishes its
// first member, starts its second asynchronously, then wins the final needed
// validation while that second member is already canonical from inert CPU A.
// A is local TLS/inert metadata; D and independent E are actual native leaves.
func ScenarioRereviewMixedWinnerSourceDrainsRunningDuplicate(t *testing.T, constructors HTTPConstructors) {
	c, wire, cpu := demandNativeFixture(t, constructors, true)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	nativeRoot := filepath.Join(t.TempDir(), "native")
	running, stop := context.WithCancel(ctx)
	operation := r9Start(func() error {
		return agent.Run(running, agent.Config{Root: nativeRoot, WorkerID: "local", SessionID: "mixed-winner-native", HostID: "local", Runtime: "synthetic-v1", Profile: "synthetic-local", RuntimeArgv: []string{binary, "-test.run=^TestDemandNativeApplicationHelper$", "--", "--demand-native-app", listener.Addr().String()}, Client: wire.generatedWorker, MaxArtifactBytes: 1 << 20, MaxConcurrent: 2, ShutdownGrace: 50 * time.Millisecond})
	})
	var connections []*net.TCPConn
	defer func() {
		stop()
		if err := operation.wait(t); err != nil && !platform.IsPureCancellation(err) {
			t.Error("native agent failed during mixed-winner control", err)
		}
		for _, connection := range connections {
			connection.Close()
		}
	}()
	accept := func(want string) (*net.TCPConn, demandNativeEvent) {
		t.Helper()
		_ = listener.SetDeadline(time.Now().Add(4 * time.Second))
		connection, e := listener.AcceptTCP()
		if e != nil {
			t.Fatal("native leaf did not reach boundary", e)
		}
		connections = append(connections, connection)
		_ = connection.SetDeadline(time.Now().Add(20 * time.Second))
		var event demandNativeEvent
		if e = json.NewDecoder(connection).Decode(&event); e != nil || event.UnitID != want {
			t.Fatal("unexpected native execution order", event, e)
		}
		return connection, event
	}
	probe := func(connection *net.TCPConn) {
		t.Helper()
		if _, e := connection.Write([]byte{'?'}); e != nil {
			t.Fatal("held native leaf disappeared", e)
		}
		var reply [1]byte
		if _, e := io.ReadFull(connection, reply[:]); e != nil || reply[0] != '!' {
			t.Fatal("native leaf was not positively alive", e)
		}
	}
	release := func(connection *net.TCPConn) {
		t.Helper()
		if _, e := connection.Write([]byte{'R'}); e != nil {
			t.Fatal(e)
		}
	}
	firstConnection, d := accept("x")
	original := cpu.env.Bundle.Members[0]
	crOwned(t, c, "demand-graph", "x", 2)
	crOwned(t, c, "demand-graph", "needed", 2)
	healthy := oneSubmission("mixed-healthy")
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
		err := c.db.QueryRow(`SELECT count(*) FROM allocation_reservations r JOIN assignments a ON a.id=r.assignment_id WHERE a.id=? AND a.final IS NULL AND NOT EXISTS(SELECT 1 FROM terminal_evidence t WHERE t.assignment_id=a.id)`, id).Scan(&count)
		if err != nil || count != want {
			t.Fatal("allocation settled without final/terminal proof", count, want, err)
		}
	}
	control := func() contracts.AssignmentControl {
		t.Helper()
		var result contracts.AssignmentControl
		receipt := contracts.Receipt{SchemaVersion: 1, RequestID: "mixed-control", AssignmentID: d.AssignmentID, WorkerID: "local", SessionID: "mixed-winner-native"}
		if e := wire.generatedWorker.Do(ctx, "POST", "/v1/control/poll", receipt, &result); e != nil {
			t.Fatal(e)
		}
		return result
	}
	none := func() {
		t.Helper()
		if out := control(); out.Revision != 0 || out.Action != "" {
			t.Fatal("partially needed/raw-only assignment received drain", out)
		}
	}
	accepted := func(unit string) bool {
		status, e := c.UnitStatus(ctx, "demand-graph", unit)
		return e == nil && status.AcceptedCandidate != ""
	}
	waitFinal := func(id string) {
		t.Helper()
		await(t, func() bool {
			var body []byte
			return c.db.QueryRow("SELECT final FROM assignments WHERE id=?", id).Scan(&body) == nil && body != nil
		})
		held(id, 0)
	}
	rights := map[string][]byte{}
	for _, id := range []string{original.Work.Assignment.AssignmentID, d.AssignmentID, e.AssignmentID} {
		var body []byte
		if err = c.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", id).Scan(&body); err != nil {
			t.Fatal(err)
		}
		rights[id] = body
		held(id, 1)
	}
	// Queue A's candidate first, but deliberately validate only after D has
	// published its first result and really begun its second granted unit.
	crPublish(t, c, cpu.env, original, 1)
	none()
	probe(firstConnection)
	release(firstConnection)
	duplicateConnection, next := accept("needed")
	if next.AssignmentID != d.AssignmentID {
		t.Fatal("second unit was not asynchronous work in original D")
	}
	await(t, func() bool {
		var n int
		return c.db.QueryRow("SELECT count(*) FROM candidates WHERE assignment_id=?", d.AssignmentID).Scan(&n) == nil && n == 1
	})
	if accepted("x") || accepted("needed") {
		t.Fatal("raw candidates became scientific acceptance")
	}
	none()
	probe(duplicateConnection)
	probe(eConnection)
	if err = c.validateNext(ctx); err != nil || !accepted("needed") || accepted("x") {
		t.Fatal("A's real validation did not leave D's first member needed", err)
	}
	none()
	probe(duplicateConnection)
	probe(eConnection) // All-members guard remains authoritative.
	if err = c.validateNext(ctx); err != nil || !accepted("x") {
		t.Fatal("D's final canonical member did not validate", err)
	}
	out := control()
	if out.Action != "drain" || out.Revision < 1 {
		t.Fatal("mixed-winner source D retained its running duplicate", out)
	}
	await(t, func() bool {
		var ack int
		return c.db.QueryRow("SELECT acked FROM assignment_controls WHERE assignment_id=?", d.AssignmentID).Scan(&ack) == nil && ack >= 1
	})
	held(d.AssignmentID, 1)
	crOwned(t, c, "demand-graph", "needed", 2)
	probe(duplicateConnection)
	probe(eConnection)
	var unexpected [1]byte
	if _, err = io.ReadFull(duplicateConnection, unexpected[:]); err != io.EOF {
		t.Fatal("drained native duplicate did not positively exit", err)
	}
	waitFinal(d.AssignmentID)
	await(t, func() bool {
		for _, base := range []string{"active", "completed"} {
			body, e := os.ReadFile(filepath.Join(nativeRoot, base, contracts.Hash([]byte(d.AssignmentID)), "journal.json"))
			if e == nil {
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
	for unit, want := range map[string]string{"x": d.AssignmentID, "needed": original.Work.Assignment.AssignmentID} {
		var source string
		if err = c.db.QueryRow(`SELECT c.assignment_id FROM acceptances a JOIN candidates c ON c.digest=a.candidate WHERE a.run_id='demand-graph' AND a.unit_id=?`, unit).Scan(&source); err != nil || source != want {
			t.Fatal("mixed canonical first winners changed", err)
		}
	}
	var paused int
	if err = c.db.QueryRow("SELECT count(*) FROM target_controls").Scan(&paused); err != nil || paused != 0 {
		t.Fatal("assignment drain paused a worker or study", err)
	}
	for id, before := range rights {
		var after []byte
		if err = c.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", id).Scan(&after); err != nil || !bytes.Equal(before, after) {
			t.Fatal("mixed-source drain renewed original rights", err)
		}
	}
	current, err := c.ManagedSession(ctx, cpu.owner.ID)
	if err != nil || !current.SlotHeld || current.ExecutionTerminal {
		t.Fatal("native drain changed CPU accounting", err)
	}
	held(original.Work.Assignment.AssignmentID, 1)
	probe(eConnection)
	release(eConnection)
	await(t, func() bool {
		var count int
		return c.db.QueryRow("SELECT count(*) FROM candidates WHERE assignment_id=?", e.AssignmentID).Scan(&count) == nil && count == 1
	})
	for tries := 0; tries < 5; tries++ {
		status, e := c.UnitStatus(ctx, "mixed-healthy", "healthy")
		if e == nil && status.AcceptedCandidate != "" {
			break
		}
		if err = c.validateNext(ctx); err != nil {
			t.Fatal(err)
		}
	}
	healthyStatus, err := c.UnitStatus(ctx, "mixed-healthy", "healthy")
	if err != nil || healthyStatus.AcceptedCandidate == "" {
		t.Fatal("independent native E was interrupted", err)
	}
	waitFinal(e.AssignmentID)
	await(t, func() bool {
		var count int
		return c.db.QueryRow("SELECT count(*) FROM assignments WHERE worker='local' AND session='mixed-winner-native' AND final IS NULL").Scan(&count) == nil && count == 0
	})
	// Controller receipt precedes the agent's durable final-delivery checkpoint.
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
}
