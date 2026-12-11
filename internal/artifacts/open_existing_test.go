package artifacts

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestOpenExistingPreservesRetainedIngressAndDoesNotInitialize(t *testing.T) {
	root := t.TempDir()
	body := []byte("retained canonical bytes")
	digest := fmt.Sprintf("%x", sha256.Sum256(body))
	if err := os.WriteFile(filepath.Join(root, digest), body, 0600); err != nil {
		t.Fatal(err)
	}
	scratch := filepath.Join(root, ".ingress-retained")
	if err := os.WriteFile(scratch, []byte("unacknowledged original bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	store, err := OpenExisting(root, 1024)
	if err != nil {
		t.Fatal(err)
	}
	file, err := store.Open(digest)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(file)
	closeErr := file.Close()
	if err != nil || closeErr != nil || string(got) != string(body) {
		t.Fatalf("retained read: %v %v", err, closeErr)
	}
	if _, err := os.Stat(scratch); err != nil {
		t.Fatal("retained ingress was removed", err)
	}
	missing := filepath.Join(root, "absent")
	if _, err := OpenExisting(missing, 1024); err == nil {
		t.Fatal("missing store initialized")
	}
	if _, err := os.Lstat(missing); !os.IsNotExist(err) {
		t.Fatal("missing store was created", err)
	}
	if _, err := OpenExisting(root, 0); err == nil {
		t.Fatal("invalid artifact limit accepted")
	}
	link := filepath.Join(t.TempDir(), "store-link")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenExisting(link, 1024); err == nil {
		t.Fatal("symlink store accepted")
	}
}
