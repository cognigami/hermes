package controller

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// This negative boundary executes only on an unsupported OS. On native Darwin
// it is compiled, not an unsupported-target execution qualification claim.
func TestUnsupportedControllerPlatformDoesNotCreateAuthorityRoot(t *testing.T) {
	if runtime.GOOS == "darwin" {
		t.Skip("unsupported-OS boundary not executed on native Darwin")
	}
	root := filepath.Join(t.TempDir(), "must-not-exist")
	cfg := ingressConfig(t, root, fixtureResourcePolicy([]string{"local"}))
	if c, e := Open(cfg); e == nil {
		c.Close()
		t.Fatal("unqualified controller execution admitted")
	}
	if _, e := os.Lstat(root); !os.IsNotExist(e) {
		t.Fatal("unsupported controller mutated authority root", e)
	}
}
