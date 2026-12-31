package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
	"hermes/internal/controllerclient"
)

func downloadTestPrivateDir(t *testing.T) string {
	t.Helper()
	path := t.TempDir()
	if err := os.Chmod(path, 0700); err != nil {
		t.Fatal(err)
	}
	return path
}
func downloadTestMetadata(t *testing.T) (controller.ManagedSession, contracts.FiniteBundleEnvelope, contracts.FiniteImportAck) {
	t.Helper()
	_, env := kaggleCLIEnvelope(t)
	owner := controller.ManagedSession{ID: env.Bundle.KaggleCPU.OwnerID, BundleID: env.Bundle.BundleID, BundleDigest: env.BundleDigest, ProviderKind: "kaggle_cpu4_planned", Execution: &kaggle.Ref{Owner: "notebook_owner", Slug: "saved-output", Version: 7, Private: true}, PreparedSource: &contracts.Artifact{Digest: contracts.Hash([]byte("pinned source")), Size: 13}, LastError: "synthetic-private-capability-marker must not be copied"}
	ack := contracts.FiniteImportAck{SchemaVersion: 1, BundleID: owner.BundleID, BundleDigest: owner.BundleDigest}
	return owner, env, ack
}
func downloadTestClient(t *testing.T, owner controller.ManagedSession, env contracts.FiniteBundleEnvelope, ack contracts.FiniteImportAck) *controllerclient.Client {
	t.Helper()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Error("request-download attempted a state-changing request")
			http.Error(w, "GET only", 405)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/v1/managed-sessions/") {
			json.NewEncoder(w).Encode(owner)
			return
		}
		switch r.URL.Path {
		case "/v1/finite/bundle":
			if r.URL.Query().Get("id") != owner.BundleID {
				t.Error("bundle identity not escaped exactly")
			}
			json.NewEncoder(w).Encode(env)
		case "/v1/finite/ack":
			if r.URL.Query().Get("bundle") != owner.BundleDigest {
				t.Error("ACK scope not exact")
			}
			json.NewEncoder(w).Encode(ack)
		default:
			t.Error("request-download attempted a non-metadata/provider endpoint")
			http.Error(w, "unexpected", 400)
		}
	}))
	t.Cleanup(server.Close)
	return &controllerclient.Client{URL: server.URL, HTTP: server.Client()}
}
func downloadTestAction(t *testing.T, version int64) contracts.DownloadAction {
	t.Helper()
	owner, env, _ := downloadTestMetadata(t)
	owner.Execution.Version = version
	destination, err := downloadPrivateDirectory(downloadTestPrivateDir(t))
	if err != nil {
		t.Fatal(err)
	}
	action, err := downloadActionFromMetadata(owner.ID, destination, owner, env)
	if err != nil {
		t.Fatal(err)
	}
	return action
}
func TestRequestDownloadMetadataOnlyAggregateAndAdvisoryReplay(t *testing.T) {
	owner, env, ack := downloadTestMetadata(t)
	client := downloadTestClient(t, owner, env, ack)
	destination := downloadTestPrivateDir(t)
	file := filepath.Join(downloadTestPrivateDir(t), "requests.json")
	var out bytes.Buffer
	args := []string{"request-download", owner.ID, destination, file}
	if handled, err := runDownloadCommand(context.Background(), client, args, &out); !handled || err != nil {
		t.Fatal("metadata-only request failed", err)
	}
	body, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var actions contracts.DownloadActions
	if err = contracts.Decode(bytes.NewReader(body), &actions); err != nil || actions.Validate() != nil || len(actions.Actions) != 1 {
		t.Fatal("invalid aggregate action file")
	}
	action := actions.Actions[0]
	if action.InventoryKnown == nil || *action.InventoryKnown || action.NeededOutputs != nil || action.HumanState != "outstanding" || !bytes.Contains(body, []byte(`"needed_outputs":null`)) || strings.Contains(string(body), "synthetic-private-capability-marker") || strings.Contains(string(body), "last_error") {
		t.Fatal("request invented output inventory or leaked private status")
	}
	for _, label := range []string{"Notebook: ", "Version: 7\n", "Destination: ", "Requests: "} {
		if !strings.Contains(out.String(), label) {
			t.Fatal("plain operator output missing label")
		}
	}
	if strings.Contains(out.String(), "](") {
		t.Fatal("operator output used hidden markdown link")
	}
	actions.Actions[0].HumanState = "downloaded"
	other := downloadTestAction(t, 8)
	actions.Actions = append(actions.Actions, other)
	body, _ = json.Marshal(actions)
	if err = os.WriteFile(file, body, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = runDownloadCommand(context.Background(), client, args, new(bytes.Buffer)); err != nil {
		t.Fatal("exact replay did not preserve advisory state", err)
	}
	after, _ := os.ReadFile(file)
	if !bytes.Equal(body, after) {
		t.Fatal("replay rewrote human state or another pending request")
	}
	conflicting := append([]string(nil), args...)
	conflicting[2] = downloadTestPrivateDir(t)
	if _, err = runDownloadCommand(context.Background(), client, conflicting, new(bytes.Buffer)); err == nil {
		t.Fatal("same action ID rebound destination")
	}
	again, _ := os.ReadFile(file)
	if !bytes.Equal(body, again) {
		t.Fatal("failed rebind changed aggregate file")
	}
}
func TestRequestDownloadRequiresVerifiedCPUAndStrictReturnedScope(t *testing.T) {
	for _, kind := range []string{"candidate-only", "native-fake", "wrong-owner", "wrong-bundle", "missing-pin", "unsafe-page-component"} {
		t.Run(kind, func(t *testing.T) {
			owner, env, ack := downloadTestMetadata(t)
			requested := owner.ID
			switch kind {
			case "candidate-only":
				owner.CandidateExecution = owner.Execution
				owner.Execution = nil
			case "native-fake":
				owner.ProviderKind = kaggle.FakeNativeDarwin
			case "wrong-owner":
				owner.ID = "different-owner"
			case "wrong-bundle":
				owner.BundleDigest = contracts.Hash([]byte("different"))
			case "missing-pin":
				owner.PreparedSource = nil
			case "unsafe-page-component":
				owner.Execution.Slug = "unsafe?access=discard"
			}
			client := downloadTestClient(t, owner, env, ack)
			file := filepath.Join(downloadTestPrivateDir(t), "actions.json")
			_, err := runDownloadCommand(context.Background(), client, []string{"request-download", requested, downloadTestPrivateDir(t), file}, new(bytes.Buffer))
			if err == nil {
				t.Fatal("unverified or foreign output identity accepted")
			}
			if _, err = os.Stat(file); !os.IsNotExist(err) {
				t.Fatal("invalid metadata created action file")
			}
		})
	}
}
func TestRequestDownloadFullOriginalFinalAckSuppressesRescue(t *testing.T) {
	owner, env, ack := downloadTestMetadata(t)
	for _, member := range env.Bundle.Members {
		ack.Members = append(ack.Members, contracts.FiniteMemberAck{AssignmentDigest: member.AssignmentDigest, FinalDigest: contracts.Hash([]byte(member.AssignmentDigest))})
	}
	client := downloadTestClient(t, owner, env, ack)
	file := filepath.Join(downloadTestPrivateDir(t), "actions.json")
	var out bytes.Buffer
	if _, err := runDownloadCommand(context.Background(), client, []string{"request-download", owner.ID, downloadTestPrivateDir(t), file}, &out); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Fatal("complete raw/final ACK created spurious rescue")
	}
	if _, err := os.Stat(file + ".lock"); !os.IsNotExist(err) {
		t.Fatal("suppressed request modified local action state")
	}
	ack.Members[0].AssignmentDigest = contracts.Hash([]byte("foreign-original-member"))
	client = downloadTestClient(t, owner, env, ack)
	if _, err := runDownloadCommand(context.Background(), client, []string{"request-download", owner.ID, downloadTestPrivateDir(t), file}, new(bytes.Buffer)); err == nil {
		t.Fatal("foreign final ACK was accepted based only on count")
	}
}
func TestDownloadActionFileRejectsCorruptAliasedOrConcurrentState(t *testing.T) {
	action := downloadTestAction(t, 7)
	for _, kind := range []string{"unknown", "duplicate-key", "duplicate-action", "partial", "symlink", "fifo", "wrong-mode", "busy-lock"} {
		t.Run(kind, func(t *testing.T) {
			root := downloadTestPrivateDir(t)
			file := filepath.Join(root, "actions.json")
			var body []byte
			switch kind {
			case "unknown":
				body = []byte(`{"schema_version":1,"actions":[],"secret":true}`)
			case "duplicate-key":
				body = []byte(`{"schema_version":1,"actions":[],"actions":[]}`)
			case "duplicate-action":
				body, _ = json.Marshal(contracts.DownloadActions{SchemaVersion: 1, Actions: []contracts.DownloadAction{action, action}})
			case "partial":
				body = []byte(`{"schema_version":1,"actions":[{`)
			case "symlink":
				target := filepath.Join(root, "target")
				if err := os.WriteFile(target, []byte("unchanged"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, file); err != nil {
					t.Fatal(err)
				}
			case "fifo":
				if err := unix.Mkfifo(file, 0600); err != nil {
					t.Fatal(err)
				}
			case "wrong-mode":
				body = []byte(`{"schema_version":1,"actions":[]}`)
			case "busy-lock":
				lock, err := os.OpenFile(file+".lock", os.O_CREATE|os.O_RDWR, 0600)
				if err != nil {
					t.Fatal(err)
				}
				defer lock.Close()
				if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
					t.Fatal(err)
				}
			}
			if body != nil {
				mode := os.FileMode(0600)
				if kind == "wrong-mode" {
					mode = 0644
				}
				if err := os.WriteFile(file, body, mode); err != nil {
					t.Fatal(err)
				}
				if kind == "wrong-mode" {
					if err := os.Chmod(file, 0644); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := saveDownloadAction(file, action); err == nil {
				t.Fatal("unsafe local action state accepted")
			}
			if body != nil {
				after, err := os.ReadFile(file)
				if err != nil || !bytes.Equal(body, after) {
					t.Fatal("failed upsert changed existing file")
				}
			}
		})
	}
	if !downloadOwnedUID(uint32(os.Getuid())) || downloadOwnedUID(uint32(os.Getuid())^1) {
		t.Fatal("file ownership guard is not current-user specific")
	}
}
func TestDownloadActionRejectsSuppliedURLsAndNonprivateDirectories(t *testing.T) {
	action := downloadTestAction(t, 7)
	for _, suffix := range []string{"?access=synthetic-private-marker", "/synthetic-private-marker"} {
		changed := action
		changed.NotebookURL += suffix
		if changed.Validate() == nil {
			t.Fatal("noncanonical or signed page URL accepted")
		}
	}
	dir := downloadTestPrivateDir(t)
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := downloadPrivateDirectory(dir); err == nil {
		t.Fatal("nonprivate destination directory accepted")
	}
	file := filepath.Join(dir, "actions.json")
	if err := saveDownloadAction(file, action); err == nil {
		t.Fatal("nonprivate action parent accepted")
	}
	if _, err := os.Stat(file + ".lock"); !os.IsNotExist(err) {
		t.Fatal("invalid parent acquired action-file side effects")
	}
}

func TestDownloadActionFileFullPreservesEveryOutstandingAction(t *testing.T) {
	action := downloadTestAction(t, 1)
	file := filepath.Join(downloadTestPrivateDir(t), "actions.json")
	actions := contracts.DownloadActions{SchemaVersion: 1, Actions: []contracts.DownloadAction{}}
	var prior []byte
	for version := int64(1); ; version++ {
		next := action
		next.ExecutionVersion = version
		next.ID = next.Identity()
		actions.Actions = append(actions.Actions, next)
		body, _ := json.Marshal(actions)
		if len(body) > contracts.MaxMetadataBytes {
			actions.Actions = actions.Actions[:len(actions.Actions)-1]
			break
		}
		prior = body
	}
	if err := os.WriteFile(file, prior, 0600); err != nil {
		t.Fatal(err)
	}
	action.ExecutionVersion = int64(len(actions.Actions) + 1)
	action.ID = action.Identity()
	if err := saveDownloadAction(file, action); err == nil {
		t.Fatal("full action file silently dropped pending requests")
	}
	after, err := os.ReadFile(file)
	if err != nil || !bytes.Equal(prior, after) {
		t.Fatal("full-file failure replaced existing action data")
	}
}
