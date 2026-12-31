package main

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controllerclient"
	"hermes/internal/operatoractions"
)

func archiveCLIFixture(t *testing.T) (contracts.DownloadAction, contracts.OutputArchiveLimits, string, string, controller.ManagedSession, contracts.FiniteBundleEnvelope) {
	t.Helper()
	owner, envelope, _ := downloadTestMetadata(t)
	destination, err := downloadPrivateDirectory(downloadTestPrivateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	a, err := downloadActionFromMetadata(owner.ID, destination, owner, envelope)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(downloadTestPrivateDir(t), "actions.json")
	if err := operatoractions.Add(file, a); err != nil {
		t.Fatal(err)
	}
	limits := contracts.OutputArchiveLimits{SchemaVersion: 1, MaxArchiveBytes: 4 << 20, MaxExpandedBytes: 8 << 20, MaxEntries: 10000, TimeoutSeconds: 10}
	data, _ := json.Marshal(limits)
	limitFile := filepath.Join(downloadTestPrivateDir(t), "limits.json")
	if err := os.WriteFile(limitFile, data, 0600); err != nil {
		t.Fatal(err)
	}
	return a, limits, file, limitFile, owner, envelope
}

func archiveCLITar(t *testing.T, files map[string][]byte) []byte {
	t.Helper()
	var out bytes.Buffer
	w := tar.NewWriter(&out)
	for name, body := range files {
		if err := w.WriteHeader(&tar.Header{Name: name, Size: int64(len(body)), Mode: 0600, Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(body); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestDownloadOutputProducesDirectoryForSeparateOrdinaryFiniteImport(t *testing.T) {
	a, limits, actionFile, limitFile, owner, env := archiveCLIFixture(t)
	ack := contracts.FiniteImportAck{SchemaVersion: 1, BundleID: env.Bundle.BundleID, BundleDigest: env.BundleDigest}
	member := env.Bundle.Members[0]
	assignment := member.Work.Assignment
	unit := member.Work.Units[0]
	payload := []byte("unchanged synthetic result payload")
	artifact := contracts.Artifact{Digest: contracts.Hash(payload), Size: int64(len(payload)), MediaType: "application/octet-stream"}
	candidate := contracts.Candidate{SchemaVersion: 1, UnitID: unit.UnitID, SpecDigest: unit.SpecDigest, AssignmentID: assignment.AssignmentID, AttemptID: "original-attempt", Outcome: "complete", Files: []contracts.ResultFile{{Path: "result.bin", Artifact: artifact}}}
	candidateDigest, _ := contracts.Digest(candidate)
	report := contracts.CandidateReport{Receipt: contracts.Receipt{SchemaVersion: 1, RequestID: "retained-original-report", WorkerID: env.Bundle.WorkerID, SessionID: env.Bundle.SessionID, AssignmentID: assignment.AssignmentID}, Candidate: candidate}
	bundleBody, _ := json.Marshal(env)
	reportBody, _ := json.Marshal(report)
	raw := archiveCLITar(t, map[string][]byte{"compact/bundle.json": bundleBody, "compact/candidates/" + candidateDigest + ".json": reportBody, "compact/blobs/" + artifact.Digest: payload, "unrelated/working.txt": []byte("must not be extracted")})
	var downloadCalls, importCalls atomic.Int32
	var permitImport atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "GET" && r.URL.Path == "/v1/managed-sessions/"+a.OwnerID:
			json.NewEncoder(w).Encode(owner)
		case r.Method == "GET" && r.URL.Path == "/v1/finite/bundle":
			json.NewEncoder(w).Encode(env)
		case r.Method == "POST" && r.URL.Path == "/v1/managed-sessions/"+a.OwnerID+"/output-archive":
			downloadCalls.Add(1)
			var got contracts.OutputArchiveRequest
			if err := contracts.Decode(r.Body, &got); err != nil || got.Validate() != nil || got.Action.ID != a.ID || got.Limits != limits {
				t.Error("archive bindings/budgets changed", err)
			}
			w.Header().Set(contracts.OutputArchivePrefixHeader, "compact")
			w.Header().Set("Trailer", contracts.OutputArchiveCompleteTrailer)
			w.Write(raw)
			w.Header().Set(contracts.OutputArchiveCompleteTrailer, "true")
		default:
			if !permitImport.Load() {
				t.Error("retrieval performed automatic import or other state mutation")
				http.Error(w, "unexpected", 400)
				return
			}
			importCalls.Add(1)
			switch {
			case r.Method == "GET" && r.URL.Path == "/v1/finite/ack":
				json.NewEncoder(w).Encode(ack)
			case r.Method == "PUT" && r.URL.Path == "/v1/finite/artifacts/"+artifact.Digest:
				body, err := io.ReadAll(r.Body)
				if err != nil || !bytes.Equal(body, payload) {
					t.Error("ordinary import payload changed", err)
				}
				json.NewEncoder(w).Encode(contracts.Acknowledgment{SchemaVersion: 1, Published: true})
			case r.Method == "POST" && r.URL.Path == "/v1/finite/candidate":
				ack.Members = []contracts.FiniteMemberAck{{AssignmentDigest: member.AssignmentDigest, RawPublished: []string{candidateDigest}}}
				json.NewEncoder(w).Encode(ack)
			default:
				t.Error("unexpected import route", r.Method, r.URL.Path)
				http.Error(w, "unexpected", 400)
			}
		}
	}))
	defer server.Close()
	client := &controllerclient.Client{URL: server.URL, HTTP: server.Client()}
	before, _ := os.ReadFile(actionFile)
	var out bytes.Buffer
	handled, err := runDownloadCommand(context.Background(), client, []string{"download-output", actionFile, a.ID, limitFile}, &out)
	if !handled || err != nil || downloadCalls.Load() != 1 || importCalls.Load() != 0 {
		t.Fatal("explicit archive retrieval failed or imported", handled, err)
	}
	var result outputArchiveResult
	if err = contracts.Decode(&out, &result); err != nil || result.ExecutionVersion != 7 || result.ArchiveBytes != int64(len(raw)) || result.Entries != 4 {
		t.Fatal("invalid completion", result, err)
	}
	archive, err := os.ReadFile(result.Archive)
	if err != nil || !bytes.Equal(archive, raw) {
		t.Fatal("original archive bytes rewritten", err)
	}
	body, err := os.ReadFile(filepath.Join(result.Directory, "bundle.json"))
	if err != nil || !bytes.Equal(body, bundleBody) {
		t.Fatal("canonical bundle bytes rewritten", err)
	}
	if _, err = os.Stat(filepath.Join(result.Directory, "unrelated")); !os.IsNotExist(err) {
		t.Fatal("unrelated working subtree extracted")
	}
	if _, err = os.Stat(filepath.Join(result.Directory, "ack.json")); !os.IsNotExist(err) {
		t.Fatal("retriever fabricated import acknowledgment")
	}
	after, _ := os.ReadFile(actionFile)
	if !bytes.Equal(before, after) {
		t.Fatal("retriever resolved/rewrote advisory action")
	}
	permitImport.Store(true)
	if err = importFiniteOutput(context.Background(), client, result.Directory, new(bytes.Buffer)); err != nil {
		t.Fatal("ordinary finite-import rejected extracted directory", err)
	}
	if importCalls.Load() != 3 {
		t.Fatal("ordinary finite-import/ACK path changed", importCalls.Load())
	}
	if _, err = runDownloadCommand(context.Background(), client, []string{"download-output", actionFile, a.ID, limitFile}, new(bytes.Buffer)); err == nil || downloadCalls.Load() != 1 {
		t.Fatal("completed download was overwritten or fetched again", err)
	}
}

func TestDownloadOutputUncertainOrMalformedArchiveNeverPublishes(t *testing.T) {
	for _, mode := range []string{"no-completion", "malformed", "oversize", "wrong-version"} {
		t.Run(mode, func(t *testing.T) {
			a, _, actionFile, limitFile, owner, env := archiveCLIFixture(t)
			if mode == "wrong-version" {
				owner.Execution.Version++
			}
			var calls atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/managed-sessions/" + a.OwnerID:
					json.NewEncoder(w).Encode(owner)
				case "/v1/finite/bundle":
					json.NewEncoder(w).Encode(env)
				default:
					calls.Add(1)
					w.Header().Set(contracts.OutputArchivePrefixHeader, "compact")
					w.Header().Set("Trailer", contracts.OutputArchiveCompleteTrailer)
					if mode == "oversize" {
						w.Header().Set("Content-Length", "999999999")
					}
					w.Write([]byte("not a complete archive"))
					if mode != "no-completion" {
						w.Header().Set(contracts.OutputArchiveCompleteTrailer, "true")
					}
				}
			}))
			defer server.Close()
			var out bytes.Buffer
			_, err := runDownloadCommand(context.Background(), &controllerclient.Client{URL: server.URL, HTTP: server.Client()}, []string{"download-output", actionFile, a.ID, limitFile}, &out)
			if err == nil || out.Len() != 0 {
				t.Fatal("uncertain archive emitted completed import path", err)
			}
			if _, err = os.Stat(filepath.Join(a.Destination, a.ID)); !os.IsNotExist(err) {
				t.Fatal("failed archive published completed directory")
			}
			if mode == "wrong-version" && calls.Load() != 0 {
				t.Fatal("changed version reached archive transport")
			}
		})
	}
}

func TestDownloadOutputRejectsMissingBudgetOrCancelActionBeforeNetwork(t *testing.T) {
	a, _, actionFile, limitFile, _, _ := archiveCLIFixture(t)
	if err := os.WriteFile(limitFile, []byte(`{"schema_version":1}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := runDownloadCommand(context.Background(), nil, []string{"download-output", actionFile, a.ID, limitFile}, new(bytes.Buffer)); err == nil {
		t.Fatal("implicit budget reached network")
	}
	if _, err := runDownloadCommand(context.Background(), nil, []string{"download-output", actionFile, "cancel-" + strings.Repeat("a", 64), limitFile}, new(bytes.Buffer)); err == nil {
		t.Fatal("unselected action reached network")
	}
}
