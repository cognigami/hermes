package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
)

func TestNativeRecoveryCLIRejectsInvalidScopeBeforeTLSOrRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "absent-root")
	requestFile := filepath.Join(t.TempDir(), "confirmation.json")
	proof := contracts.NativeTerminationConfirmation{SchemaVersion: 1, RequestID: "confirm-original", WorkerID: "worker", SessionID: "original-session", AssignmentID: "original-assignment", AssignmentDigest: contracts.Hash([]byte("original assignment")), ExpectedJournalDigest: contracts.Hash([]byte("original journal")), ExecutionTerminated: true, EvidenceKind: "operator_exact_execution_terminated", Reason: "Synthetic exact externally confirmed termination"}
	body, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(requestFile, body, 0600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"--root", "relative", requestFile},
		{"--root", root, "--timeout", "0", requestFile},
		{"--root", root, "--max-artifact-bytes", "0", requestFile},
		{"--root", root, "--max-artifact-bytes", "9223372036854775807", requestFile},
		{"--root", root, "--runtime", "arbitrary-runtime", requestFile},
		{"--root", root, "--session", "replacement-session", requestFile},
		{"--root", root},
	} {
		var out bytes.Buffer
		if err := runNativeRecoveryCommand(args, &out); err == nil || out.Len() != 0 {
			t.Fatal("invalid recovery command admitted or emitted receipt")
		}
		if _, err := os.Lstat(root); !os.IsNotExist(err) {
			t.Fatal("invalid recovery created host root", err)
		}
	}
	// The compiled normal main dispatcher must reach proof validation without
	// reading missing TLS files or falling through into runtime/registration.
	proof.ExecutionTerminated = false
	body, _ = json.Marshal(proof)
	if err := os.WriteFile(requestFile, body, 0600); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, executable, "-test.run=^TestApplicationAgentMainEntry$", "--", "--application-agent-main", "recover-terminated", "--root", root, requestFile).CombinedOutput()
	if err == nil || !bytes.Contains(output, []byte("positive external execution termination confirmation required")) {
		t.Fatalf("normal command proof preflight: %v %s", err, output)
	}
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatal("missing proof initialized host root", err)
	}
}

func TestNativeRecoveryRequestAcceptsOnlyPairedClosedSelection(t *testing.T) {
	proof := contracts.NativeTerminationConfirmation{SchemaVersion: 1, RequestID: "closed-original", WorkerID: "worker", SessionID: "session", AssignmentID: "assignment", AssignmentDigest: contracts.Hash([]byte("original")), ExpectedJournalDigest: contracts.Hash([]byte("journal")), ExecutionTerminated: true, EvidenceKind: "operator_exact_execution_terminated", Reason: "synthetic positive termination", ClosedManifestPath: "closed.json", ClosedCandidateDigest: contracts.Hash([]byte("canonical candidate"))}
	path := filepath.Join(t.TempDir(), "confirmation.json")
	body, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	decoded, err := readNativeRecoveryRequest(path)
	if err != nil || decoded != proof || decoded.Validate() != nil {
		t.Fatal("normal strict confirmation input lost closed selection", decoded, err)
	}
	proof.ClosedCandidateDigest = ""
	body, _ = json.Marshal(proof)
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := runNativeRecoveryCommand([]string{"--root", filepath.Join(t.TempDir(), "absent"), path}, &output); err == nil || !strings.Contains(err.Error(), "closed result recovery") || output.Len() != 0 {
		t.Fatal("unpaired selection passed validation or reached TLS/root", err)
	}
}

func TestNativeRecoveryRequestFileIsStrictBoundedRegular(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "request.json")
	for _, body := range []string{
		`{"force":true,"reason":"PRIVATE-INPUT-MARKER"}`,
		`{"schema_version":1} {"schema_version":1}`,
		strings.Repeat(" ", contracts.MaxMetadataBytes+1),
	} {
		if err := os.WriteFile(file, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		_, err := readNativeRecoveryRequest(file)
		if err == nil || strings.Contains(err.Error(), "PRIVATE-INPUT-MARKER") {
			t.Fatal("request parser accepted unsupported data or exposed contents")
		}
	}
	link := filepath.Join(dir, "link.json")
	if err := os.Symlink(file, link); err != nil {
		t.Fatal(err)
	}
	if _, err := readNativeRecoveryRequest(link); err == nil {
		t.Fatal("symlink request accepted")
	}
	fifo := filepath.Join(dir, "fifo.json")
	if err := unix.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readNativeRecoveryRequest(fifo); err == nil {
		t.Fatal("nonregular request accepted")
	}
}
