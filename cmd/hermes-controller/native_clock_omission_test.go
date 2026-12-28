package main

import (
	"bytes"
	"context"
	"encoding/json"
	"hermes/internal/contracts"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestNativeClockOmissionMainIssuesNoImplicitClocks(t *testing.T) {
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
	policyFile := filepath.Join(dir, "policy.json")
	cmsWrite(t, policyFile, policy)
	args := []string{"-test.run=^TestFiniteMainEntryHelper$", "--", "--finite-main-helper", "--root", filepath.Join(dir, "controller"), "--listen", address, "--workers", "worker", "--resource-policy", policyFile, "--ca", ca, "--cert", cert, "--key", key, "--validator", executable}
	command := exec.Command(executable, args...)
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
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for {
		request, _ := http.NewRequestWithContext(ctx, "GET", operator.URL+"/v1/status?run=native-clock-omission", nil)
		response, connectErr := operator.HTTP.Do(request)
		if connectErr == nil {
			response.Body.Close()
			break
		}
		select {
		case <-ctx.Done():
			stop()
			t.Fatalf("controller startup: %v %s", connectErr, output.String())
		case <-time.After(10 * time.Millisecond):
		}
	}
	registration := contracts.WorkerRegistration{SchemaVersion: 1, RequestID: "native-omission-register", WorkerID: "worker", SessionID: "native-omission-session", HostID: "worker", GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, TotalSpoolBytes: new(int64),
		Observed: contracts.HostObservation{Resources: vector, AvailableSpoolBytes: vector.SpoolBytes, HardTreeMemory: "unknown", Source: "synthetic_test"}}
	var budget contracts.HostBudget
	if err := worker.Do(ctx, "POST", "/v1/register", registration, &budget); err != nil {
		t.Fatal(err)
	}
	unit := contracts.Unit{SchemaVersion: 1, UnitID: "native-omission-unit", SpecDigest: contracts.Hash([]byte("synthetic native clock omission")), Operation: "synthetic", Runtime: "synthetic-v1", Validator: "synthetic-v1"}
	submission := contracts.Submission{SchemaVersion: 1, RequestID: "native-omission-submit", RunID: "native-clock-omission", Units: []contracts.Unit{unit}, Packages: []contracts.Package{{SchemaVersion: 1, PackageID: "native-omission-package", Units: []contracts.UnitRef{{UnitID: unit.UnitID, SpecDigest: unit.SpecDigest}}}}}
	if err := operator.Do(ctx, "POST", "/v1/runs", submission, nil); err != nil {
		t.Fatal(err)
	}
	poll := contracts.PollRequest{SchemaVersion: 1, RequestID: "native-omission-poll", WorkerID: registration.WorkerID, SessionID: registration.SessionID}
	// Keep the raw assignment to distinguish true omission from JSON null,
	// explicit zero and year-one timestamps.
	var work struct {
		Assignment    map[string]json.RawMessage `json:"assignment"`
		SchemaVersion int                        `json:"schema_version"`
		Package       *contracts.Package         `json:"package,omitempty"`
		Units         []contracts.Unit           `json:"units,omitempty"`
		Budget        *contracts.HostBudget      `json:"budget,omitempty"`
	}
	if err := worker.Do(ctx, "POST", "/v1/poll", poll, &work); err != nil {
		t.Fatal(err)
	}
	if work.Assignment == nil {
		t.Fatal("native assignment not issued")
	}
	for _, field := range []string{"stop_new_units_at", "terminate_at", "handoff_deadline"} {
		if value, present := work.Assignment[field]; present {
			t.Fatalf("future connected-native %s present: %s", field, value)
		}
	}
	stop()
}

func TestNativeClockOmissionMainHasNoDurationKnobs(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"native-stop-after", "native-terminate-after", "native-handoff-after"} {
		t.Run(name, func(t *testing.T) {
			args := []string{"-test.run=^TestFiniteMainEntryHelper$", "--", "--finite-main-helper", "--" + name + "=12h"}
			output, err := exec.Command(executable, args...).CombinedOutput()
			if err == nil || !bytes.Contains(output, []byte("flag provided but not defined: -"+name)) {
				t.Fatalf("unrequested native lifetime flag remains: %v %s", err, output)
			}
		})
	}
}
