package kaggle

import (
	"context"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Exercise the literal bootstrap helper, not an independently maintained copy.
// No generated notebook, agent, application or provider operation is executed.
func TestNotebookExplicitWritableLeaves(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable; bootstrap filesystem behavior not exercised")
	}
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	program := "import os, pathlib, stat, sys\n" + notebookDirectories + `
root = pathlib.Path(sys.argv[1])

def refused(operation):
    try:
        operation()
    except (RuntimeError, OSError):
        return
    raise AssertionError("unqualified path accepted")

saved = root / "saved"
saved.mkdir()
for name in ("private", "metadata", "saved/publication"):
    leaf = root / name
    assert writable_directory(str(leaf)) == leaf
    assert leaf.is_dir() and not leaf.is_symlink()
    assert stat.S_IMODE(leaf.stat().st_mode) & 0o077 == 0
    marker = leaf / "retained-state"
    marker.write_bytes(b"unchanged")
    assert writable_directory(str(leaf)) == leaf
    assert marker.read_bytes() == b"unchanged"

# No ancestor creation, input/saved creation, or alternate placement.
refused(lambda: writable_directory(str(root / "absent-parent" / "leaf")))
assert not (root / "absent-parent").exists()
refused(lambda: directory(str(root / "absent-input")))
refused(lambda: directory(str(root / "absent-saved")))
assert not (root / "absent-input").exists()
assert not (root / "absent-saved").exists()

foreign = root / "foreign-file"
foreign.write_bytes(b"preserved")
refused(lambda: writable_directory(str(foreign)))
assert foreign.read_bytes() == b"preserved"

target = root / "target"
target.mkdir()
link = root / "linked-leaf"
link.symlink_to(target, target_is_directory=True)
refused(lambda: writable_directory(str(link)))
refused(lambda: writable_directory(str(link / "new-leaf")))
assert list(target.iterdir()) == []
print("explicit writable leaves checked")
`
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, "-I", "-c", program, root)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("bootstrap directory behavior: %v\n%s", err, output)
	}
	t.Logf("%s", output)
}
