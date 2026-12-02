package operatoractions

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
)

func privateTestDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return dir
}
func testAction(cancel bool) contracts.DownloadAction {
	unknown := false
	a := contracts.DownloadAction{Kind: "manual_saved_outputs", OwnerID: "managed-example", BundleID: "original-bundle", BundleDigest: strings.Repeat("a", 64), PreparedSourceDigest: strings.Repeat("b", 64), ExecutionOwner: "example-owner", ExecutionSlug: "example-notebook", ExecutionVersion: 7, ExecutionPrivate: true, NotebookURL: "https://www.kaggle.com/code/example-owner/example-notebook", Destination: "/private/downloads", InventoryKnown: &unknown, ReasonCode: "operator_requested", HumanState: "outstanding"}
	if cancel {
		a.Kind = "manual_cancel_execution"
		a.ReasonCode = "all_members_redundant"
		a.Destination = ""
		a.InventoryKnown = nil
	}
	a.ID = a.Identity()
	return a
}
func TestAddMixedKindsPreservesHumanMarkersAndBoundIdentity(t *testing.T) {
	file := filepath.Join(privateTestDir(t), "operator-actions.json")
	download, cancel := testAction(false), testAction(true)
	for _, a := range []contracts.DownloadAction{download, cancel} {
		if err := Add(file, a); err != nil {
			t.Fatal(err)
		}
	}
	info, err := os.Stat(file)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("aggregate was not private")
	}
	lock, err := os.Stat(file + ".lock")
	if err != nil || !lock.Mode().IsRegular() || lock.Mode().Perm() != 0600 || lock.Size() != 0 {
		t.Fatal("stable private empty lock missing")
	}
	body, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var actions contracts.DownloadActions
	if err = contracts.Decode(bytes.NewReader(body), &actions); err != nil || len(actions.Actions) != 2 {
		t.Fatal("mixed aggregate missing a kind")
	}
	actions.Actions[0].HumanState = "downloaded"
	actions.Actions[1].HumanState = "cancel_requested"
	resolved := cancel
	resolved.ExecutionVersion = 8
	resolved.ID = resolved.Identity()
	resolved.HumanState = "resolved"
	actions.Actions = append(actions.Actions, resolved)
	before, err := json.Marshal(actions)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(file, before, 0600); err != nil {
		t.Fatal(err)
	}
	for _, a := range []contracts.DownloadAction{download, cancel, resolved} {
		if err = Add(file, a); err != nil {
			t.Fatal("exact replay failed", err)
		}
	}
	after, err := os.ReadFile(file)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("replay changed advisory state or unrelated actions")
	}
	afterLock, err := os.Stat(file + ".lock")
	if err != nil || !os.SameFile(lock, afterLock) {
		t.Fatal("replay replaced the shared lock")
	}
	changed := cancel
	changed.PreparedSourceDigest = strings.Repeat("c", 64)
	if err = Add(file, changed); err == nil {
		t.Fatal("same cancellation identity rebound its source pin")
	}
	after, err = os.ReadFile(file)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("conflict overwrote existing action state")
	}
}
func TestAddCancellationRejectsLockAndFileHazardsWithoutReplacement(t *testing.T) {
	for _, kind := range []string{"lock-mode", "lock-nonempty", "lock-symlink", "lock-fifo", "lock-busy", "file-mode", "file-symlink", "file-fifo", "file-directory", "unknown", "duplicate-key", "duplicate-action", "partial", "trailing", "oversized"} {
		t.Run(kind, func(t *testing.T) {
			dir := privateTestDir(t)
			file := filepath.Join(dir, "operator-actions.json")
			action := testAction(true)
			if err := Add(file, action); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			target := ""
			targetBody := []byte("unchanged local target")
			switch kind {
			case "lock-mode":
				if err = os.Chmod(file+".lock", 0644); err != nil {
					t.Fatal(err)
				}
			case "lock-nonempty":
				if err = os.WriteFile(file+".lock", []byte("not empty"), 0600); err != nil {
					t.Fatal(err)
				}
			case "lock-symlink", "lock-fifo":
				if err = os.Remove(file + ".lock"); err != nil {
					t.Fatal(err)
				}
				if kind == "lock-fifo" {
					err = unix.Mkfifo(file+".lock", 0600)
				} else {
					target = filepath.Join(dir, "lock-target")
					if err = os.WriteFile(target, targetBody, 0600); err == nil {
						err = os.Symlink(target, file+".lock")
					}
				}
				if err != nil {
					t.Fatal(err)
				}
			case "lock-busy":
				held, e := os.OpenFile(file+".lock", os.O_RDWR, 0)
				if e != nil {
					t.Fatal(e)
				}
				defer held.Close()
				if e = unix.Flock(int(held.Fd()), unix.LOCK_EX|unix.LOCK_NB); e != nil {
					t.Fatal(e)
				}
			case "file-mode":
				if err = os.Chmod(file, 0644); err != nil {
					t.Fatal(err)
				}
			case "file-symlink", "file-fifo", "file-directory":
				if err = os.Remove(file); err != nil {
					t.Fatal(err)
				}
				switch kind {
				case "file-fifo":
					err = unix.Mkfifo(file, 0600)
				case "file-directory":
					err = os.Mkdir(file, 0700)
				case "file-symlink":
					target = filepath.Join(dir, "file-target")
					if err = os.WriteFile(target, targetBody, 0600); err == nil {
						err = os.Symlink(target, file)
					}
				}
				if err != nil {
					t.Fatal(err)
				}
			default:
				switch kind {
				case "unknown":
					before = []byte(`{"schema_version":1,"actions":[],"unknown":true}`)
				case "duplicate-key":
					before = []byte(`{"schema_version":1,"actions":[],"actions":[]}`)
				case "duplicate-action":
					before, err = json.Marshal(contracts.DownloadActions{SchemaVersion: 1, Actions: []contracts.DownloadAction{action, action}})
				case "partial":
					before = []byte(`{"schema_version":1,"actions":[{`)
				case "trailing":
					before = append(before, []byte(` {}`)...)
				case "oversized":
					before = bytes.Repeat([]byte(" "), contracts.MaxMetadataBytes+1)
				}
				if err != nil {
					t.Fatal(err)
				}
				if err = os.WriteFile(file, before, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err = Add(file, action); err == nil {
				t.Fatal("unsafe shared action state accepted")
			}
			if info, e := os.Lstat(file); e == nil && info.Mode().IsRegular() {
				after, e := os.ReadFile(file)
				if e != nil || !bytes.Equal(before, after) {
					t.Fatal("failed action projection replaced existing data")
				}
			}
			if target != "" {
				after, e := os.ReadFile(target)
				if e != nil || !bytes.Equal(after, targetBody) {
					t.Fatal("action writer followed a symlink target")
				}
			}
		})
	}
}
func TestAddCancellationFullAggregatePreservesAllRecords(t *testing.T) {
	file := filepath.Join(privateTestDir(t), "operator-actions.json")
	actions := contracts.DownloadActions{SchemaVersion: 1, Actions: []contracts.DownloadAction{}}
	// Count serialized records once, rather than repeatedly encoding the growing file.
	empty, _ := json.Marshal(actions)
	size := len(empty)
	var pending contracts.DownloadAction
	for version := int64(1); ; version++ {
		a := testAction(version%2 == 0)
		a.ExecutionVersion = version
		a.ID = a.Identity()
		record, err := json.Marshal(a)
		if err != nil {
			t.Fatal(err)
		}
		extra := len(record)
		if len(actions.Actions) > 0 {
			extra++
		}
		if size+extra > contracts.MaxMetadataBytes {
			pending = a
			break
		}
		size += extra
		actions.Actions = append(actions.Actions, a)
	}
	before, err := json.Marshal(actions)
	if err != nil || len(before) != size || len(before) > contracts.MaxMetadataBytes {
		t.Fatal("invalid full-file fixture")
	}
	if err = os.WriteFile(file, before, 0600); err != nil {
		t.Fatal(err)
	}
	if err = Add(file, pending); err == nil || !strings.Contains(err.Error(), "archive completed") {
		t.Fatal("full mixed aggregate dropped records")
	}
	after, err := os.ReadFile(file)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("full-file failure changed action data")
	}
}
func TestPrivateDirectoryNeverRepairsOrCreatesParents(t *testing.T) {
	private := privateTestDir(t)
	canonical, err := PrivateDirectory(private)
	if err != nil || !filepath.IsAbs(canonical) {
		t.Fatal("private current-UID directory rejected")
	}
	missing := filepath.Join(private, "missing")
	if _, err = PrivateDirectory(missing); err == nil {
		t.Fatal("missing directory created")
	}
	if _, err = os.Stat(missing); !os.IsNotExist(err) {
		t.Fatal("directory guard changed filesystem")
	}
	public := privateTestDir(t)
	if err = os.Chmod(public, 0755); err != nil {
		t.Fatal(err)
	}
	if err = Add(filepath.Join(public, "operator-actions.json"), testAction(true)); err == nil {
		t.Fatal("nonprivate parent accepted")
	}
	if _, err = os.Stat(filepath.Join(public, "operator-actions.json.lock")); !os.IsNotExist(err) {
		t.Fatal("invalid parent acquired lock side effects")
	}
	link := filepath.Join(private, "link")
	if err = os.Symlink(private, link); err != nil {
		t.Fatal(err)
	}
	if _, err = PrivateDirectory(link); err == nil {
		t.Fatal("symlink parent accepted")
	}
}
