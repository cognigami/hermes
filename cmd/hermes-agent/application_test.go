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
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controllerclient"
	"hermes/internal/controllerhttp"
)

var applicationLiteralArguments = []string{"-B", "fixture application with spaces.py", "$(not-a-command); literal", "", "repeated", "repeated"}

func TestApplicationAgentMainEntry(t *testing.T) {
	marker := -1
	for i, value := range os.Args {
		if value == "--application-agent-main" {
			marker = i
			break
		}
	}
	if marker < 0 {
		return
	}
	os.Args = append([]string{"hermes-agent"}, os.Args[marker+1:]...)
	flag.CommandLine = flag.NewFlagSet("hermes-agent", flag.ContinueOnError)
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(3)
	}
	os.Exit(0)
}
func TestApplicationRuntimeArgumentParsing(t *testing.T) {
	var arguments []string
	flags := flag.NewFlagSet("runtime literal args", flag.ContinueOnError)
	flags.Func("runtime-arg", "literal argument", func(value string) error { return appendRuntimeArgument(&arguments, value) })
	for _, value := range applicationLiteralArguments {
		if err := flags.Parse([]string{"--runtime-arg=" + value}); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(arguments, applicationLiteralArguments) {
		t.Fatal("runtime argv changed", arguments)
	}
	before := append([]string(nil), arguments...)
	if err := flags.Parse([]string{"--runtime-arg=bad\x00argument"}); err == nil || !reflect.DeepEqual(arguments, before) {
		t.Fatal("NUL accepted or partially appended")
	}
}
func TestApplicationAgentArtifactBoundsFailBeforeTLSOrRoot(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"-1", "0", "9223372036854775807"} {
		root := filepath.Join(t.TempDir(), "missing")
		bounded, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		output, err := exec.CommandContext(bounded, executable, "-test.run=^TestApplicationAgentMainEntry$", "--", "--application-agent-main", "--root", root, "--max-artifact-bytes="+value).CombinedOutput()
		cancel()
		if err == nil || !bytes.Contains(output, []byte("max-artifact-bytes")) {
			t.Fatalf("invalid artifact bound: %v %s", err, output)
		}
		if _, err = os.Lstat(root); !os.IsNotExist(err) {
			t.Fatal("invalid bound created host root", err)
		}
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
	{
		n := len(applicationLiteralArguments)
		if len(args) < n+3 || !reflect.DeepEqual(args[:n], applicationLiteralArguments) {
			return errors.New("application prefix arguments lost order or literal bytes")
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
	if work.Assignment.Runtime != expectedRuntime || work.Assignment.Profile != expectedProfile || work.Units[0].Validator != expectedValidator {
		return errors.New("application identities/profile differ from CLI")
	}
	for _, input := range work.Units[0].Inputs {
		body, err := os.ReadFile(filepath.Join(filepath.Dir(*manifest), "inputs", input.Digest))
		if err != nil {
			return err
		}
		if contracts.Hash(body) != input.Digest || int64(len(body)) != input.Size {
			return errors.New("actual staged application input mismatch")
		}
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
		if name == "worker:synthetic-local" {
			if err = os.WriteFile(filepath.Join(dir, "worker.pem"), certPEM, 0600); err != nil {
				t.Fatal(err)
			}
			if err = os.WriteFile(filepath.Join(dir, "worker-key.pem"), keyPEM, 0600); err != nil {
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
	return caPath, filepath.Join(dir, "server.pem"), filepath.Join(dir, "server-key.pem"), client(pair(3, "operator", x509.ExtKeyUsageClientAuth)), client(pair(4, "worker:synthetic-local", x509.ExtKeyUsageClientAuth))
}

func TestApplicationAgentCLIUsesIdentitiesArgumentsAndArtifactLimit(t *testing.T) {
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
			profile := contracts.ResourceProfile{ID: profileID, Conservative: true, Allocation: contracts.Allocation{Resources: contracts.ResourceVector{CPUMilli: 250, MemoryBytes: 128 << 20, SpoolBytes: 16 << 20}}}
			vector := contracts.ResourceVector{CPUMilli: 1000, MemoryBytes: 512 << 20, SpoolBytes: 64 << 20}
			baseline := contracts.ResourceVector{CPUMilli: 100, MemoryBytes: 64 << 20, SpoolBytes: 8 << 20}
			policy := &contracts.ResourcePolicy{SchemaVersion: 1, Revision: 1, ControllerHostID: "controller", TransferSlots: 1, ValidatorSlots: 1,
				TransferReservation:  contracts.ResourceVector{CPUMilli: 100, MemoryBytes: 4 << 20, SpoolBytes: 2 << 20},
				ValidatorReservation: contracts.ResourceVector{CPUMilli: 100, MemoryBytes: 64 << 20, SpoolBytes: 4 << 20},
				Hosts:                []contracts.HostApproval{{HostID: "controller", Limits: vector, Baseline: baseline, MaxAssignments: 1}, {HostID: "synthetic-local", WorkerID: "synthetic-local", Limits: vector, Baseline: baseline, MaxAssignments: 1}},
				Profiles:             []contracts.ResourceProfile{profile}}
			validatorPrefix := append([]string{executable, "-test.run=^TestApplicationProcessHelper$", "--", "application-validator"}, applicationLiteralArguments...)
			validatorPrefix = append(validatorPrefix, runtimeID, validatorID, profileID)
			cfg := controller.Config{Root: filepath.Join(dir, "controller"), Workers: []string{"synthetic-local"}, Runtime: runtimeID, Validator: validatorID, Profile: profileID, ResourcePolicy: policy, ValidatorArgv: validatorPrefix, MaxArtifactBytes: 2 << 20}
			c, err := controller.Open(cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := c.Close(); err != nil {
					t.Error(err)
				}
			})
			ca, cert, key, operator, _ := applicationTLS(t, dir, "")
			serverCert, err := tls.LoadX509KeyPair(cert, key)
			if err != nil {
				t.Fatal(err)
			}
			caBytes, err := os.ReadFile(ca)
			if err != nil {
				t.Fatal(err)
			}
			roots := x509.NewCertPool()
			if !roots.AppendCertsFromPEM(caBytes) {
				t.Fatal("fixture CA invalid")
			}
			server := httptest.NewUnstartedServer(controllerhttp.Handler(c))
			server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverCert}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert}
			server.StartTLS()
			t.Cleanup(server.Close)
			operator.URL = server.URL
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			validated := make(chan error, 1)
			go func() { validated <- c.RunValidators(ctx) }()
			t.Cleanup(func() {
				cancel()
				if err := <-validated; err != nil && err != context.Canceled {
					t.Error("validator exit", err)
				}
			})
			unit := contracts.Unit{SchemaVersion: 1, UnitID: "application-unit", SpecDigest: contracts.Hash([]byte("CLI identities and literal arguments fixture")), Operation: "application-fixture", Runtime: runtimeID, Validator: validatorID}
			if custom {
				// This actual staged input is larger than the old connected CLI's
				// hard-coded 1 MiB maximum, but within the supplied 2 MiB limit.
				input := bytes.Repeat([]byte("x"), (1<<20)+128)
				artifact := contracts.Artifact{Digest: contracts.Hash(input), Size: int64(len(input)), MediaType: "application/octet-stream"}
				if err = operator.Publish(ctx, artifact.Digest, artifact.Size, "", bytes.NewReader(input)); err != nil {
					t.Fatal(err)
				}
				unit.Inputs = []contracts.Artifact{artifact}
			}
			submission := contracts.Submission{SchemaVersion: 1, RequestID: "application-submit", RunID: "application-run", Units: []contracts.Unit{unit}, Packages: []contracts.Package{{SchemaVersion: 1, PackageID: "application-package", Units: []contracts.UnitRef{{UnitID: unit.UnitID, SpecDigest: unit.SpecDigest}}}}}
			if err = operator.Do(ctx, "POST", "/v1/runs", submission, nil); err != nil {
				t.Fatal(err)
			}
			baseArgs := func(hostRoot string) []string {
				return []string{"-test.run=^TestApplicationAgentMainEntry$", "--", "--application-agent-main", "--root", hostRoot, "--session", "application-session", "--url", server.URL, "--ca", ca, "--cert", filepath.Join(dir, "worker.pem"), "--key", filepath.Join(dir, "worker-key.pem"), "--runtime", executable}
			}
			args := baseArgs(filepath.Join(dir, "agent"))
			if custom {
				args = append(args, "--runtime-id", runtimeID, "--profile-id", profileID, "--max-artifact-bytes=2097152")
			}
			prefix := append([]string{"-test.run=^TestApplicationProcessHelper$", "--", "application-runtime"}, applicationLiteralArguments...)
			prefix = append(prefix, runtimeID, validatorID, profileID)
			for _, value := range prefix {
				args = append(args, "--runtime-arg="+value)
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
			stopAgent := func() {
				once.Do(func() {
					_ = command.Process.Signal(syscall.SIGTERM)
					select {
					case exit = <-done:
					case <-time.After(5 * time.Second):
						_ = command.Process.Kill()
						exit = <-done
					}
				})
			}
			t.Cleanup(stopAgent) // Agent joins first, then validator/server/controller.
			for {
				var status contracts.Status
				if err = operator.Do(ctx, "GET", "/v1/status?run=application-run", nil, &status); err != nil {
					stopAgent()
					t.Fatalf("status: %v %s", err, output.String())
				}
				if status.ValidationFailures != 0 || status.Conflicts != 0 || status.UncertainAssignments != 0 {
					stopAgent()
					t.Fatalf("native application failed: %+v %s", status, output.String())
				}
				if status.Units == 1 && status.Accepted == 1 && status.Quiescent {
					break
				}
				select {
				case <-ctx.Done():
					stopAgent()
					t.Fatalf("native CLI application did not finish: %+v %s", status, output.String())
				case <-time.After(10 * time.Millisecond):
				}
			}
			stopAgent()
			if exit != nil {
				t.Fatalf("agent CLI stop: %v %s", exit, output.String())
			}
			if custom {
				for _, name := range []string{"runtime-id", "profile-id"} {
					hostRoot := filepath.Join(dir, "missing-"+name)
					invalid := append(baseArgs(hostRoot), "--"+name+"=")
					bounded, finish := context.WithTimeout(context.Background(), 2*time.Second)
					out, err := exec.CommandContext(bounded, executable, invalid...).CombinedOutput()
					finish()
					if err == nil || !bytes.Contains(out, []byte("incomplete agent config")) {
						t.Fatalf("explicit empty identity became a default: %v %s", err, out)
					}
					if _, err = os.Lstat(hostRoot); !os.IsNotExist(err) {
						t.Fatal("empty identity created host root", err)
					}
				}
			}
		})
	}
}
