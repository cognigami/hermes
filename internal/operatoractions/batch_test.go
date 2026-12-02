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

func TestAddAllMixed64PreservesHumanStateAndReplayDoesNotReplace(t *testing.T) {
	path := filepath.Join(privateTestDir(t), "operator-actions.json")
	var batch []contracts.DownloadAction
	for i := int64(1); i <= 64; i++ {
		a := testAction(i%2 == 0)
		a.ExecutionVersion = i
		a.ID = a.Identity()
		batch = append(batch, a)
	}
	marked := batch[0]
	marked.HumanState = "downloaded"
	unrelated := testAction(true)
	unrelated.ExecutionVersion = 9999
	unrelated.ID = unrelated.Identity()
	unrelated.HumanState = "resolved"
	if err := AddAll(path, []contracts.DownloadAction{marked, unrelated}); err != nil {
		t.Fatal(err)
	}
	lock, err := os.Stat(path + ".lock")
	if err != nil {
		t.Fatal(err)
	}
	if err = AddAll(path, batch); err != nil {
		t.Fatal("mixed 64-action merge failed", err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var file contracts.DownloadActions
	if err = contracts.Decode(bytes.NewReader(before), &file); err != nil || file.Validate() != nil || len(file.Actions) != 65 {
		t.Fatal("batch lost or duplicated records")
	}
	states := map[string]string{}
	for _, a := range file.Actions {
		states[a.ID] = a.HumanState
	}
	if states[marked.ID] != "downloaded" || states[unrelated.ID] != "resolved" {
		t.Fatal("batch replaced existing human state")
	}
	beforeInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = AddAll(path, batch); err != nil {
		t.Fatal("batch replay failed", err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("batch replay changed aggregate")
	}
	afterInfo, err := os.Stat(path)
	if err != nil || !os.SameFile(beforeInfo, afterInfo) {
		t.Fatal("replay unnecessarily replaced aggregate")
	}
	afterLock, err := os.Stat(path + ".lock")
	if err != nil || !os.SameFile(lock, afterLock) {
		t.Fatal("batch replaced stable lock")
	}
}
func TestAddAllRejectsWholeIncomingSetWithoutPartialReplacement(t *testing.T) {
	for _, kind := range []string{"existing-conflict", "incoming-duplicate", "incoming-conflict", "invalid-action"} {
		t.Run(kind, func(t *testing.T) {
			path := filepath.Join(privateTestDir(t), "operator-actions.json")
			original := testAction(true)
			if err := Add(path, original); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			fresh := original
			fresh.ExecutionVersion++
			fresh.ID = fresh.Identity()
			bad := original
			bad.PreparedSourceDigest = strings.Repeat("c", 64)
			batch := []contracts.DownloadAction{fresh, bad}
			switch kind {
			case "incoming-duplicate":
				batch = []contracts.DownloadAction{fresh, fresh}
			case "incoming-conflict":
				bad = fresh
				bad.PreparedSourceDigest = strings.Repeat("c", 64)
				batch = []contracts.DownloadAction{fresh, bad}
			case "invalid-action":
				bad = fresh
				bad.ReasonCode = "unrecognized"
				batch = []contracts.DownloadAction{fresh, bad}
			}
			if err = AddAll(path, batch); err == nil {
				t.Fatal("invalid incoming set partially accepted")
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatal("batch failure published an earlier member")
			}
			afterInfo, err := os.Stat(path)
			if err != nil || !os.SameFile(info, afterInfo) {
				t.Fatal("batch failure replaced original file")
			}
			var file contracts.DownloadActions
			if err = json.Unmarshal(after, &file); err != nil || len(file.Actions) != 1 {
				t.Fatal("failed set changed action membership")
			}
		})
	}
}
func TestAddAllEmptyHasNoFilesystemEffects(t *testing.T) {
	missing := filepath.Join(privateTestDir(t), "missing-parent", "operator-actions.json")
	if err := AddAll(missing, nil); err != nil {
		t.Fatal("empty set inspected a missing parent", err)
	}
	if _, err := os.Stat(filepath.Dir(missing)); !os.IsNotExist(err) {
		t.Fatal("empty set created a directory")
	}
	if err := AddAll("not-an-absolute-path", []contracts.DownloadAction{}); err != nil {
		t.Fatal("empty set performed path validation")
	}
	path := filepath.Join(privateTestDir(t), "operator-actions.json")
	if err := Add(path, testAction(true)); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lock, err := os.OpenFile(path+".lock", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	if err = AddAll(path, nil); err != nil {
		t.Fatal("empty set tried to acquire the file lock", err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("empty set touched action file")
	}
}
