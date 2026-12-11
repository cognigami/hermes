package main

import (
	"bytes"
	"context"
	"fmt"
	"hermes/internal/contracts"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"
)

// Exercise the ordinary command's configuration plumbing and same-root replay;
// the fixture never launches an application or touches a provider.
func TestNativeLifetimesMainFutureIssuancePreservesOriginal(t *testing.T) {
	dir := t.TempDir()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err = listener.Close(); err != nil {
		t.Fatal(err)
	}
	ca, cert, key, operator, worker := applicationTLS(t, dir, "https://"+address)
	vector := contracts.ResourceVector{CPUMilli: 1000, MemoryBytes: 512 << 20, SpoolBytes: 64 << 20}
	policy := &contracts.ResourcePolicy{SchemaVersion: 1, Revision: 1, ControllerHostID: "controller", TransferSlots: 1, ValidatorSlots: 1, AllowSyntheticBackend: true,
		TransferReservation: contracts.ResourceVector{CPUMilli: 100, MemoryBytes: 4 << 20, SpoolBytes: 1 << 20}, ValidatorReservation: contracts.ResourceVector{CPUMilli: 100, MemoryBytes: 64 << 20, SpoolBytes: 4 << 20},
		Hosts:    []contracts.HostApproval{{HostID: "controller", Limits: vector, MaxAssignments: 1}, {HostID: "worker", WorkerID: "worker", Limits: vector, MaxAssignments: 1}},
		Profiles: []contracts.ResourceProfile{{ID: "synthetic-local", Conservative: true, Allocation: contracts.Allocation{Resources: contracts.ResourceVector{CPUMilli: 250, MemoryBytes: 128 << 20, SpoolBytes: 8 << 20}}}}}
	policyFile, root := filepath.Join(dir, "policy.json"), filepath.Join(dir, "controller")
	cmsWrite(t, policyFile, policy)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	start := func(extra ...string) func() {
		t.Helper()
		args := []string{"-test.run=^TestFiniteMainEntryHelper$", "--", "--finite-main-helper", "--root", root, "--listen", address, "--workers", "worker", "--resource-policy", policyFile, "--ca", ca, "--cert", cert, "--key", key, "--validator", executable}
		command := exec.Command(executable, append(args, extra...)...)
		var output bytes.Buffer
		command.Stdout, command.Stderr = &output, &output
		if err := command.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- command.Wait() }()
		var once sync.Once
		stop := func() {
			once.Do(func() {
				_ = command.Process.Signal(syscall.SIGTERM)
				select {
				case err := <-done:
					if err != nil {
						t.Errorf("controller shutdown: %v %s", err, output.String())
					}
				case <-time.After(7 * time.Second):
					_ = command.Process.Kill()
					<-done
					t.Errorf("controller shutdown watchdog: %s", output.String())
				}
			})
		}
		t.Cleanup(stop)
		for {
			request, _ := http.NewRequestWithContext(ctx, "GET", operator.URL+"/v1/status?run=native-lifetimes", nil)
			response, connectErr := operator.HTTP.Do(request)
			if connectErr == nil {
				response.Body.Close()
				return stop
			}
			select {
			case <-ctx.Done():
				stop()
				t.Fatalf("controller startup: %v %s", connectErr, output.String())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	stop := start()
	registration := contracts.WorkerRegistration{SchemaVersion: 1, RequestID: "native-lifetimes-register", WorkerID: "worker", SessionID: "native-lifetimes-session", HostID: "worker", GOOS: runtime.GOOS, GOARCH: runtime.GOARCH,
		Observed: contracts.HostObservation{Resources: vector, AvailableSpoolBytes: vector.SpoolBytes, HardTreeMemory: "unknown", Source: "synthetic_test"}}
	var budget contracts.HostBudget
	if err := worker.Do(ctx, "POST", "/v1/register", registration, &budget); err != nil {
		t.Fatal(err)
	}
	unit := contracts.Unit{SchemaVersion: 1, UnitID: "native-lifetimes-unit", SpecDigest: contracts.Hash([]byte("synthetic native lifetime fixture")), Operation: "synthetic", Runtime: "synthetic-v1", Validator: "synthetic-v1"}
	submission := contracts.Submission{SchemaVersion: 1, RequestID: "native-lifetimes-submit", RunID: "native-lifetimes", Units: []contracts.Unit{unit}, Packages: []contracts.Package{{SchemaVersion: 1, PackageID: "native-lifetimes-package", Units: []contracts.UnitRef{{UnitID: unit.UnitID, SpecDigest: unit.SpecDigest}}}}}
	if err := operator.Do(ctx, "POST", "/v1/runs", submission, nil); err != nil {
		t.Fatal(err)
	}
	poll := contracts.PollRequest{SchemaVersion: 1, RequestID: "native-lifetimes-original-poll", WorkerID: registration.WorkerID, SessionID: registration.SessionID}
	issue := func(stopAfter, terminateAfter, handoffAfter time.Duration) contracts.Work {
		t.Helper()
		before := time.Now().UTC()
		var work contracts.Work
		if err := worker.Do(ctx, "POST", "/v1/poll", poll, &work); err != nil {
			t.Fatal(err)
		}
		after := time.Now().UTC()
		if work.Assignment == nil {
			t.Fatal("native assignment not issued")
		}
		if err := work.Assignment.Validate(); err != nil {
			t.Fatal(err)
		}
		for _, bound := range []struct {
			time  time.Time
			after time.Duration
		}{{work.Assignment.StopNewUnitsAt, stopAfter}, {work.Assignment.TerminateAt, terminateAfter}, {work.Assignment.HandoffDeadline, handoffAfter}} {
			if bound.time.Before(before.Add(bound.after)) || bound.time.After(after.Add(bound.after)) {
				t.Fatal("assignment did not use configured native lifetime", fmt.Sprint(bound))
			}
		}
		return work
	}
	original := issue(5*time.Minute, 6*time.Minute, 7*time.Minute)
	receipt := contracts.Receipt{SchemaVersion: 1, RequestID: "native-lifetimes-receipt", AssignmentID: original.Assignment.AssignmentID, WorkerID: registration.WorkerID, SessionID: registration.SessionID}
	if err := worker.Do(ctx, "POST", "/v1/receipt", receipt, nil); err != nil {
		t.Fatal(err)
	}
	stop()
	stop = start("--native-stop-after=12h", "--native-terminate-after=13h", "--native-handoff-after=14h")
	var replay contracts.Work
	if err := worker.Do(ctx, "POST", "/v1/poll", poll, &replay); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(replay.Assignment, original.Assignment) {
		t.Fatal("restart with future lifetimes changed original assignment", replay.Assignment, original.Assignment)
	}
	receipt.RequestID = "native-lifetimes-final"
	if err := worker.Do(ctx, "POST", "/v1/final", contracts.FinalReport{Receipt: receipt, NeverStarted: []string{unit.UnitID}}, nil); err != nil {
		t.Fatal(err)
	}
	poll.RequestID = "native-lifetimes-future-poll"
	future := issue(12*time.Hour, 13*time.Hour, 14*time.Hour)
	if future.Assignment.AssignmentID == original.Assignment.AssignmentID {
		t.Fatal("future issuance replayed original assignment")
	}
	stop()
}
