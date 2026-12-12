package operatoractions

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestReadPrivateActionsPreservesAdvisoryBytes(t *testing.T) {
	path := filepath.Join(privateTestDir(t), "actions.json")
	a := testAction(false)
	a.HumanState = "downloaded"
	if err := Add(path, a); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	actions, err := Read(path)
	if err != nil || len(actions.Actions) != 1 || actions.Actions[0].HumanState != "downloaded" {
		t.Fatal("private advisory read changed identity/state", actions, err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatal("read rewrote advisory markers", err)
	}
	if err = os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err = Read(path); err == nil {
		t.Fatal("public action file accepted")
	}
}

func TestReadActionsRefusesLinksAndNonregularInputs(t *testing.T) {
	dir := privateTestDir(t)
	original := filepath.Join(dir, "actions.json")
	if err := Add(original, testAction(false)); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.json")
	if err := os.Symlink(original, link); err != nil {
		t.Fatal(err)
	}
	if _, err := Read(link); err == nil {
		t.Fatal("symlink action file accepted")
	}
	if _, err := Read(dir); err == nil {
		t.Fatal("directory accepted as action file")
	}
	if _, err := Read("relative.json"); err == nil {
		t.Fatal("relative action path accepted")
	}
}
