package artifacts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestOpenObserverCountsSuccessfulAndFailedAttempts(t *testing.T) {
	store, err := New(filepath.Join(t.TempDir(), "artifacts"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	const payload = "verified payload"
	sum := sha256.Sum256([]byte(payload))
	digest := hex.EncodeToString(sum[:])
	var attempts []string
	store.TestObserveOpen = func(digest string) { attempts = append(attempts, digest) }
	if err = store.Publish(context.Background(), digest, int64(len(payload)), strings.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	if err = store.Contains(digest, int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 0 {
		t.Fatal("publication/metadata unexpectedly opened canonical payload", attempts)
	}
	file, err := store.Open(digest)
	if err != nil {
		t.Fatal(err)
	}
	if err = file.Close(); err != nil {
		t.Fatal(err)
	}
	missing := strings.Repeat("0", 64)
	if file, err = store.Open(missing); !errors.Is(err, os.ErrNotExist) {
		if file != nil {
			file.Close()
		}
		t.Fatal("missing artifact did not retain its real error", err)
	}
	if file, err = store.Open("invalid"); err == nil {
		file.Close()
		t.Fatal("invalid digest accepted")
	}
	if !reflect.DeepEqual(attempts, []string{digest, missing, "invalid"}) {
		t.Fatal("observer missed an attempted open", attempts)
	}
}
