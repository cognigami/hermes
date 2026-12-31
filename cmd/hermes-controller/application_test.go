package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"

	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controllerclient"
)

var applicationLiteralArguments = []string{"-B", "fixture validator with spaces.py", "$(not-a-command); literal", "", "repeated", "repeated"}

func TestApplicationValidatorArgumentParsing(t *testing.T) {
	var arguments []string
	flags := flag.NewFlagSet("literal arguments", flag.ContinueOnError)
	flags.Func("validator-arg", "literal argument", func(value string) error { return appendValidatorArgument(&arguments, value) })
	for _, value := range applicationLiteralArguments {
		if err := flags.Parse([]string{"--validator-arg=" + value}); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(arguments, applicationLiteralArguments) {
		t.Fatal("literal argument order changed", arguments)
	}
	before := append([]string(nil), arguments...)
	if err := flags.Parse([]string{"--validator-arg=bad\x00argument"}); err == nil || !reflect.DeepEqual(arguments, before) {
		t.Fatal("NUL argument accepted or partially appended")
	}
}

func TestControllerEmptyApplicationIdentitiesFailBeforeRootCreation(t *testing.T) {
	c, cfg, _ := finiteRuntimeFixture(t)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ca, cert, key, _, _ := applicationTLS(t, dir, "https://127.0.0.1:1")
	policyFile := filepath.Join(dir, "policy.json")
	cmsWrite(t, policyFile, cfg.ResourcePolicy)
	for _, name := range []string{"runtime-id", "validator-id", "profile-id"} {
		t.Run(name, func(t *testing.T) {
			root := filepath.Join(dir, "missing-"+name)
			args := []string{"-test.run=^TestFiniteMainEntryHelper$", "--", "--finite-main-helper", "--root", root, "--validator", executable, "--resource-policy", policyFile, "--ca", ca, "--cert", cert, "--key", key, "--" + name + "="}
			output, err := exec.Command(executable, args...).CombinedOutput()
			if err == nil || !bytes.Contains(output, []byte("incomplete controller config")) {
				t.Fatalf("empty identity did not fail at Config.Open: %v %s", err, output)
			}
			if _, err = os.Lstat(root); !os.IsNotExist(err) {
				t.Fatal("invalid identity created controller root", err)
			}
		})
	}
}

// A compiled application/validator child, not a fake controller handler. The
// native agent supplies all real grants, candidates, receipt and final messages.
func TestApplicationProcessHelper(t *testing.T) {
	marker := -1
	for i, value := range os.Args {
		if value == "--" {
			marker = i
			break
		}
	}
	if marker < 0 || marker+1 >= len(os.Args) {
		return
	}
	role, args := os.Args[marker+1], os.Args[marker+2:]
	if role != "application-runtime" && role != "application-validator" {
		return
	}
	if err := applicationProcess(role, args); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	os.Exit(0) // No testing-package PASS text on protocol/verdict stdout.
}
func applicationProcess(role string, args []string) error {
	var expectedRuntime, expectedValidator, expectedProfile string
	if role == "application-validator" {
		n := len(applicationLiteralArguments)
		if len(args) < n+3 || !reflect.DeepEqual(args[:n], applicationLiteralArguments) {
			return errors.New("validator prefix arguments lost order or literal bytes")
		}
		expectedRuntime, expectedValidator, expectedProfile = args[n], args[n+1], args[n+2]
		args = args[n+3:]
	}
	flags := flag.NewFlagSet(role, flag.ContinueOnError)
	manifest := flags.String("manifest", "", "manifest")
	output := flags.String("output", "", "output")
	root := flags.String("root", "", "result root")
	unitFile := flags.String("unit", "", "pinned unit")
	if err := flags.Parse(args); err != nil {
		return err
	}
	load := func(path string, value any) error {
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer file.Close()
		return contracts.Decode(file, value)
	}
	if role == "application-validator" {
		var candidate contracts.Candidate
		var unit contracts.Unit
		if err := load(*manifest, &candidate); err != nil {
			return err
		}
		if err := load(*unitFile, &unit); err != nil {
			return err
		}
		if err := candidate.Validate(); err != nil {
			return err
		}
		if err := unit.Validate(); err != nil {
			return err
		}
		if len(candidate.Files) != 1 || candidate.Files[0].Path != "result.json" {
			return errors.New("unexpected application result file")
		}
		body, err := os.ReadFile(filepath.Join(*root, "result.json"))
		if err != nil {
			return err
		}
		file := candidate.Files[0].Artifact
		if contracts.Hash(body) != file.Digest || int64(len(body)) != file.Size {
			return errors.New("result artifact mismatch")
		}
		var result struct {
			Value            int
			Runtime, Profile string
		}
		if err = contracts.Decode(bytes.NewReader(body), &result); err != nil {
			return err
		}
		valid := unit.Runtime == expectedRuntime && unit.Validator == expectedValidator && candidate.UnitID == unit.UnitID && candidate.SpecDigest == unit.SpecDigest && result.Value == 42 && result.Runtime == expectedRuntime && result.Profile == expectedProfile
		return json.NewEncoder(os.Stdout).Encode(contracts.Verdict{SchemaVersion: 1, Valid: valid, Reason: "application identities, profile and ordered literal validator argv checked"})
	}
	var work struct {
		SchemaVersion int                   `json:"schema_version"`
		Assignment    *contracts.Assignment `json:"assignment"`
		Units         []contracts.Unit      `json:"units"`
	}
	if err := load(*manifest, &work); err != nil {
		return err
	}
	if work.Assignment == nil || len(work.Units) != 1 {
		return errors.New("expected one real application assignment")
	}
	send := func(kind, unitID, path string) error {
		return contracts.WriteMessage(os.Stdout, contracts.Message{SchemaVersion: 1, Type: kind, UnitID: unitID, ManifestPath: path})
	}
	if err := send("ready", "", ""); err != nil {
		return err
	}
	reader := contracts.MessageReader(os.Stdin)
	grant, err := contracts.ReadMessage(reader)
	if err != nil {
		return err
	}
	unit := work.Units[0]
	if grant.Type != "execute_unit" || grant.UnitID != unit.UnitID {
		return errors.New("expected exact real unit grant")
	}
	body, err := json.Marshal(struct {
		Value            int
		Runtime, Profile string
	}{42, work.Assignment.Runtime, work.Assignment.Profile})
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(*output, "result.json"), body, 0600); err != nil {
		return err
	}
	candidate := contracts.Candidate{SchemaVersion: 1, UnitID: unit.UnitID, SpecDigest: unit.SpecDigest, AssignmentID: work.Assignment.AssignmentID, AttemptID: work.Assignment.AssignmentID, Outcome: "complete", Files: []contracts.ResultFile{{Path: "result.json", Artifact: contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/json"}}}}
	body, err = json.Marshal(candidate)
	if err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(*output, "candidate.json"), body, 0600); err != nil {
		return err
	}
	if err = send("unit_result", unit.UnitID, "candidate.json"); err != nil {
		return err
	}
	published, err := contracts.ReadMessage(reader)
	if err != nil {
		return err
	}
	if published.Type != "published" || published.UnitID != unit.UnitID {
		return errors.New("publication acknowledgment missing")
	}
	finish, err := contracts.ReadMessage(reader)
	if err != nil {
		return err
	}
	if finish.Type != "finish" {
		return errors.New("unexpected additional grant")
	}
	return send("finished", "", "")
}

func applicationTLS(t *testing.T, dir, url string) (string, string, string, *controllerclient.Client, *controllerclient.Client) {
	t.Helper()
	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "application-fixture-ca"}, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(dir, "ca.pem")
	if err = os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	pair := func(serial int64, name string, usage x509.ExtKeyUsage) tls.Certificate {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		cert := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: name}, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}}
		if usage == x509.ExtKeyUsageServerAuth {
			cert.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		}
		body, err := x509.CreateCertificate(rand.Reader, cert, ca, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		keyBody, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		certPEM, keyPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: body}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyBody})
		if usage == x509.ExtKeyUsageServerAuth {
			if err = os.WriteFile(filepath.Join(dir, "server.pem"), certPEM, 0600); err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(filepath.Join(dir, "server-key.pem"), keyPEM, 0600); err != nil {
				t.Fatal(err)
			}
		}
		result, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	pair(2, "server", x509.ExtKeyUsageServerAuth)
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	client := func(cert tls.Certificate) *controllerclient.Client {
		transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, Certificates: []tls.Certificate{cert}}}
		t.Cleanup(transport.CloseIdleConnections)
		return &controllerclient.Client{URL: url, HTTP: &http.Client{Transport: transport, Timeout: time.Second}}
	}
	return caPath, filepath.Join(dir, "server.pem"), filepath.Join(dir, "server-key.pem"), client(pair(3, "operator", x509.ExtKeyUsageClientAuth)), client(pair(4, "worker:worker", x509.ExtKeyUsageClientAuth))
}

func TestControllerApplicationStartupIdentitiesAndValidatorArguments(t *testing.T) {
	for _, custom := range []bool{false, true} {
		t.Run(fmt.Sprintf("custom-%t", custom), func(t *testing.T) {
			dir := t.TempDir()
			executable, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			runtimeID, validatorID, profileID := "synthetic-v1", "synthetic-v1", "synthetic-local"
			if custom {
				runtimeID, validatorID, profileID = "python-study-v1", "application-validator-v1", "application-small"
			}
			vector := contracts.ResourceVector{CPUMilli: 1000, MemoryBytes: 512 << 20, SpoolBytes: 64 << 20}
			baseline := contracts.ResourceVector{CPUMilli: 100, MemoryBytes: 64 << 20, SpoolBytes: 8 << 20}
			policy := &contracts.ResourcePolicy{SchemaVersion: 1, Revision: 1, ControllerHostID: "controller", TransferSlots: 1, ValidatorSlots: 1,
				TransferReservation: contracts.ResourceVector{CPUMilli: 100, MemoryBytes: 4 << 20, SpoolBytes: 1 << 20}, ValidatorReservation: contracts.ResourceVector{CPUMilli: 100, MemoryBytes: 64 << 20, SpoolBytes: 4 << 20},
				Hosts:    []contracts.HostApproval{{HostID: "controller", Limits: vector, Baseline: baseline, MaxAssignments: 1}, {HostID: "worker", WorkerID: "worker", Limits: vector, Baseline: baseline, MaxAssignments: 1}},
				Profiles: []contracts.ResourceProfile{{ID: profileID, Conservative: true, Allocation: contracts.Allocation{Resources: contracts.ResourceVector{CPUMilli: 250, MemoryBytes: 128 << 20, SpoolBytes: 8 << 20}}}}}
			cfg := controller.Config{Root: filepath.Join(dir, "controller"), Workers: []string{"worker"}, Runtime: runtimeID, Validator: validatorID, Profile: profileID, ResourcePolicy: policy, ValidatorArgv: []string{executable}, MaxArtifactBytes: 1 << 20}
			seed, err := controller.Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			data := []byte("inert Linux application descriptor: planning only, never executed")
			artifact := contracts.Artifact{Digest: contracts.Hash(data), Size: int64(len(data)), MediaType: "application/octet-stream"}
			err = seed.PublishArtifact(context.Background(), artifact.Digest, artifact.Size, "", bytes.NewReader(data))
			err = errors.Join(err, seed.Close())
			if err != nil {
				t.Fatal(err)
			}
			planning := kpcConfig(contracts.FiniteRuntimeRef{Runtime: runtimeID, GOOS: "linux", GOARCH: "amd64", ISABaseline: "v1", Executable: artifact})
			planningFile, policyFile := filepath.Join(dir, "planning.json"), filepath.Join(dir, "policy.json")
			if err = os.WriteFile(planningFile, kpcBytes(t, planning, nil), 0600); err != nil {
				t.Fatal(err)
			}
			cmsWrite(t, policyFile, policy)
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			address := listener.Addr().String()
			if err = listener.Close(); err != nil {
				t.Fatal(err)
			}
			ca, cert, key, operator, worker := applicationTLS(t, dir, "https://"+address)
			args := []string{"-test.run=^TestFiniteMainEntryHelper$", "--", "--finite-main-helper", "--root", cfg.Root, "--listen", address, "--workers", "worker", "--resource-policy", policyFile, "--ca", ca, "--cert", cert, "--key", key, "--validator", executable, "--kaggle-cpu-planning-config", planningFile}
			if custom {
				args = append(args, "--runtime-id", runtimeID, "--validator-id", validatorID, "--profile-id", profileID)
			}
			prefix := append([]string{"-test.run=^TestApplicationProcessHelper$", "--", "application-validator"}, applicationLiteralArguments...)
			prefix = append(prefix, runtimeID, validatorID, profileID)
			for _, value := range prefix {
				args = append(args, "--validator-arg="+value)
			}
			command := exec.Command(executable, args...)
			var output bytes.Buffer
			command.Stdout, command.Stderr = &output, &output
			if err = command.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- command.Wait() }()
			var once sync.Once
			var exit error
			stopMain := func() {
				once.Do(func() {
					// These fixture-owned clients outlive the joined worker. Close
					// unused/background-dial connections before server shutdown,
					// including the failure-cleanup path, not only in later cleanups.
					operator.HTTP.CloseIdleConnections()
					worker.HTTP.CloseIdleConnections()
					_ = command.Process.Signal(syscall.SIGTERM)
					select {
					case exit = <-done:
					// main permits five seconds for HTTP shutdown, then joins its
					// owned loops. The test watchdog must not kill it at that same
					// boundary and conceal a real shutdown result/error.
					case <-time.After(7 * time.Second):
						_ = command.Process.Kill()
						exit = <-done
					}
				})
			}
			t.Cleanup(stopMain)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			for {
				request, _ := http.NewRequestWithContext(ctx, "GET", operator.URL+"/v1/status?run=not-yet-submitted", nil)
				response, connectErr := operator.HTTP.Do(request)
				if connectErr == nil {
					response.Body.Close()
					break
				}
				select {
				case <-ctx.Done():
					stopMain()
					t.Fatalf("controller startup: %v %s", connectErr, output.String())
				case <-time.After(10 * time.Millisecond):
				}
			}
			submit := func(id string) contracts.Unit {
				t.Helper()
				unit := contracts.Unit{SchemaVersion: 1, UnitID: id, SpecDigest: contracts.Hash([]byte(id)), Operation: "application-fixture", Runtime: runtimeID, Validator: validatorID}
				submission := contracts.Submission{SchemaVersion: 1, RequestID: id + "-submit", RunID: id + "-run", Units: []contracts.Unit{unit}, Packages: []contracts.Package{{SchemaVersion: 1, PackageID: id + "-package", Units: []contracts.UnitRef{{UnitID: id, SpecDigest: unit.SpecDigest}}}}}
				if err := operator.Do(ctx, "POST", "/v1/runs", submission, nil); err != nil {
					t.Fatal(err)
				}
				return unit
			}
			submit("native-application")
			active, stopAgent := context.WithCancel(ctx)
			worked := make(chan error, 1)
			go func() {
				worked <- agent.Run(active, agent.Config{Root: filepath.Join(dir, "agent"), WorkerID: "worker", HostID: "worker", SessionID: "application-session", Runtime: runtimeID, Profile: profileID, RuntimeArgv: []string{executable, "-test.run=^TestApplicationProcessHelper$", "--", "application-runtime"}, Client: worker, MaxArtifactBytes: 1 << 20, MaxConcurrent: 1, ShutdownGrace: 100 * time.Millisecond})
			}()
			var agentOnce sync.Once
			stopWorker := func() {
				agentOnce.Do(func() {
					stopAgent()
					if err := <-worked; err != nil && err != context.Canceled {
						t.Error("native agent exit", err)
					}
				})
			}
			t.Cleanup(stopWorker) // Registered after main: join agent before main/root close.
			for {
				var status contracts.Status
				if err = operator.Do(ctx, "GET", "/v1/status?run=native-application-run", nil, &status); err != nil {
					t.Fatal(err)
				}
				if status.ValidationFailures != 0 || status.Conflicts != 0 || status.UncertainAssignments != 0 {
					t.Fatalf("application failed: %+v", status)
				}
				if status.Accepted == 1 && status.Quiescent {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatalf("application did not validate: %+v", status)
				case <-time.After(10 * time.Millisecond):
				}
			}
			stopWorker()
			planned := submit("planned-application")
			now := time.Now().UTC()
			request := contracts.KaggleCPUPlanRequest{SchemaVersion: 1, RequestID: "application-plan", BundleID: "application-bundle", MemberLimit: 1, StopNewUnitsAt: now.Add(time.Minute), TerminateAt: now.Add(2 * time.Minute), HandoffDeadline: now.Add(3 * time.Minute)}
			var bundle contracts.FiniteBundleEnvelope
			if err = operator.Do(ctx, "POST", "/v1/finite/kaggle-cpu-plan", request, &bundle); err != nil {
				t.Fatal(err)
			}
			if err = bundle.Validate(); err != nil {
				t.Fatal(err)
			}
			if len(bundle.Bundle.Members) != 1 || len(bundle.Bundle.RuntimeRefs) != 1 || bundle.Bundle.RuntimeRefs[0].Runtime != runtimeID {
				t.Fatal("CLI startup did not configure application runtime catalog", bundle)
			}
			member := bundle.Bundle.Members[0]
			if member.Work.Assignment.Runtime != runtimeID || member.Work.Assignment.Profile != profileID || len(member.Work.Units) != 1 || member.Work.Units[0].UnitID != planned.UnitID || member.Work.Units[0].Validator != validatorID {
				t.Fatal("configured application identities/profile not used", member)
			}
			stopMain()
			if exit != nil {
				t.Fatalf("controller did not shut down cleanly: %v %s", exit, output.String())
			}
		})
	}
}
