package kaggle

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"math"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func notebookPhysicalBytes(t *testing.T, cfg notebookConfiguration) int64 {
	t.Helper()
	var total int64
	for _, file := range cfg.Executables {
		total += file.Artifact.Size
	}
	for _, file := range cfg.Metadata {
		body, err := base64.StdEncoding.DecodeString(file.Body)
		if err != nil {
			t.Fatal(err)
		}
		total += int64(len(body))
	}
	return total
}

func TestNotebookExecutableDestinationsAndCallerRemainImmutable(t *testing.T) {
	plan, spec := nbFixture(t)
	spec.Runtimes[0].Argv = append(spec.Runtimes[0].Argv, "--literal-support", spec.Runtimes[0].SupportPaths[spec.Runtimes[0].Reference.Support[0].Digest])
	before, _ := json.Marshal(spec)
	source, err := GenerateNotebook(plan, spec)
	if err != nil {
		t.Fatal(err)
	}
	after, _ := json.Marshal(spec)
	if !bytes.Equal(before, after) {
		t.Fatal("render mutated caller argv, references or support map")
	}
	cfg := nbConfiguration(t, source)
	if len(cfg.Executables) != 2 || cfg.Executables[0].Source != spec.AgentPath || cfg.Executables[1].Source != spec.Runtimes[0].Argv[0] {
		t.Fatal("agent/runtime executable source set incomplete", cfg.Executables)
	}
	if cfg.AgentPath != path.Join(spec.MetadataDirectory, "exec-"+spec.AgentArtifact.Digest) {
		t.Fatal("agent command still uses mounted source", cfg.AgentPath)
	}
	for _, file := range cfg.Metadata {
		if file.Name != "approved-runtimes.json" {
			continue
		}
		body, _ := base64.StdEncoding.DecodeString(file.Body)
		var bindings []struct {
			Argv         []string          `json:"argv"`
			SupportPaths map[string]string `json:"support_paths"`
		}
		if err = json.Unmarshal(body, &bindings); err != nil {
			t.Fatal(err)
		}
		want := path.Join(spec.MetadataDirectory, "exec-"+spec.Runtimes[0].Reference.Executable.Digest)
		if len(bindings) != 1 || bindings[0].Argv[0] != want || strings.Join(bindings[0].Argv[1:], "\x00") != strings.Join(spec.Runtimes[0].Argv[1:], "\x00") {
			t.Fatal("runtime deployment rewrote something other than argv[0]", bindings)
		}
		support := spec.Runtimes[0].Reference.Support[0].Digest
		if bindings[0].SupportPaths[support] != spec.Runtimes[0].SupportPaths[support] {
			t.Fatal("read-only support was copied or rebound")
		}
	}
	prepared := strings.Index(source.Text, "metadata_root = prepare_deployment(CONFIG)")
	version := strings.Index(source.Text, "build = subprocess.run")
	finite := strings.Index(source.Text, `"finite-run"`)
	if prepared < 0 || version <= prepared || finite <= version {
		t.Fatal("execution precedes complete deployment")
	}
	if strings.Contains(source.Text, "os.access(") || strings.Contains(source.Text, "metadata_budget_bytes") {
		t.Fatal("old executable-source/budget contract retained in fresh source")
	}
}

func TestNotebookDeploymentPhysicalDedupAndBounds(t *testing.T) {
	plan, spec := nbFixture(t)
	// Two approved roles with identical bytes name one physical destination.
	spec.AgentArtifact = spec.Runtimes[0].Reference.Executable
	source, err := GenerateNotebook(plan, spec)
	if err != nil {
		t.Fatal(err)
	}
	cfg := nbConfiguration(t, source)
	if len(cfg.Executables) != 1 {
		t.Fatal("duplicate physical executable copy charged", cfg.Executables)
	}
	spec.DeploymentBudgetBytes = notebookPhysicalBytes(t, cfg)
	if _, err = GenerateNotebook(plan, spec); err != nil {
		t.Fatal("exact post-rewrite serialized allocation rejected", err)
	}
	spec.DeploymentBudgetBytes--
	if _, err = GenerateNotebook(plan, spec); err == nil {
		t.Fatal("one-byte-short executable allocation accepted")
	}
	for _, change := range []func(*TrustedBootstrapSpec){
		func(s *TrustedBootstrapSpec) { s.DeploymentBudgetBytes = 0 },
		func(s *TrustedBootstrapSpec) {
			s.DeploymentBudgetBytes = plan.Bundle.Bundle.Members[0].Work.Budget.Approval.Baseline.SpoolBytes + 1
		},
		func(s *TrustedBootstrapSpec) { s.MaxArtifactBytes = s.AgentArtifact.Size - 1 },
		func(s *TrustedBootstrapSpec) {
			s.AgentArtifact.Size = math.MaxInt64 - 1
			s.MaxArtifactBytes = math.MaxInt64 - 1
		},
	} {
		_, candidate := nbFixture(t)
		change(&candidate)
		if got, err := GenerateNotebook(plan, candidate); err == nil || got.Text != "" {
			t.Fatal("unapproved/overflowing deployment rendered", err)
		}
	}
}

func deploymentFixture(t *testing.T) notebookConfiguration {
	t.Helper()
	plan, spec := nbFixture(t)
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spec.InputRoot = filepath.Join(root, "input")
	spec.AgentPath = filepath.Join(spec.InputRoot, "agent")
	spec.PrivateRoot = filepath.Join(root, "private")
	spec.SavedWorkingRoot = filepath.Join(root, "saved")
	spec.PublicationRoot = filepath.Join(spec.SavedWorkingRoot, "compact")
	spec.MetadataDirectory = filepath.Join(root, "deployment")
	spec.Runtimes[0].Argv[0] = filepath.Join(spec.InputRoot, "application")
	for digest := range spec.Runtimes[0].SupportPaths {
		spec.Runtimes[0].SupportPaths[digest] = filepath.Join(spec.InputRoot, "support")
	}
	source, err := GenerateNotebook(plan, spec)
	if err != nil {
		t.Fatal(err)
	}
	cfg := nbConfiguration(t, source)
	contents := map[string][]byte{}
	for _, body := range []string{"supplied numerical input", "prequalified executable bytes", "prequalified support bytes", "prequalified infrastructure agent bytes"} {
		for _, item := range cfg.Artifacts {
			if item.Artifact.Size == int64(len(body)) && item.Artifact.Digest == contracts.Hash([]byte(body)) {
				contents[item.Path] = []byte(body)
			}
		}
	}
	for _, item := range cfg.Artifacts {
		body, ok := contents[item.Path]
		if !ok {
			t.Fatal("missing inert source fixture", item.Path)
		}
		if err = os.MkdirAll(filepath.Dir(item.Path), 0700); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(item.Path, body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return cfg
}

func runDeploymentHelper(t *testing.T, cfg notebookConfiguration, mode string) ([]byte, error) {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable; literal deployment helper not exercised")
	}
	program := "import base64, hashlib, json, os, pathlib, stat, sys\n" + notebookDirectories + notebookDeployment + `
config = json.load(sys.stdin)
mode = sys.argv[1]
if mode == "partial-copy":
    original = write_all
    def fail_copy(fd, body):
        os.write(fd, body[:1])
        raise OSError("controlled partial deployment")
    write_all = fail_copy
    try:
        prepare_deployment(config)
    except OSError:
        pass
    else:
        raise AssertionError("partial-copy fault did not fire")
    write_all = original
    target = pathlib.Path(config["metadata_directory"]) / config["executables"][0]["name"]
    before = target.stat()
    assert before.st_size == 1 and stat.S_IMODE(before.st_mode) == 0o500
    try:
        prepare_deployment(config)
    except RuntimeError:
        pass
    else:
        raise AssertionError("partial target replaced or accepted")
    assert target.stat().st_ino == before.st_ino and target.stat().st_size == 1
    assert len(list(target.parent.iterdir())) == 1
elif mode == "fsync-retry":
    original_sync = os.fsync
    def fail_file_sync(fd):
        if stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError("controlled file sync failure")
        original_sync(fd)
    os.fsync = fail_file_sync
    try:
        prepare_deployment(config)
    except OSError:
        pass
    else:
        raise AssertionError("file sync failure ignored")
    target = pathlib.Path(config["metadata_directory"]) / config["executables"][0]["name"]
    before = target.stat()
    assert before.st_size == config["executables"][0]["artifact"]["size"]
    os.fsync = original_sync
    prepare_deployment(config)
    assert target.stat().st_ino == before.st_ino
else:
    root = prepare_deployment(config)
    before = {p.name: p.stat().st_ino for p in root.iterdir()}
    prepare_deployment(config)
    assert before == {p.name: p.stat().st_ino for p in root.iterdir()}
print("literal filesystem deployment only; no executable invoked")
`
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, python, "-I", "-c", program, mode)
	body, _ := json.Marshal(cfg)
	cmd.Stdin = bytes.NewReader(body)
	return cmd.CombinedOutput()
}

func TestNotebookLiteralDeploymentCopies0600SourcesWithoutExecuting(t *testing.T) {
	cfg := deploymentFixture(t)
	output, err := runDeploymentHelper(t, cfg, "success")
	if err != nil {
		t.Fatalf("literal deployment: %v\n%s", err, output)
	}
	for _, item := range cfg.Artifacts {
		info, err := os.Stat(item.Path)
		if err != nil || info.Mode().Perm() != 0600 {
			t.Fatal("mounted source permissions changed", err)
		}
	}
	for _, file := range cfg.Executables {
		target := filepath.Join(cfg.MetadataDirectory, file.Name)
		body, err := os.ReadFile(target)
		if err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(target)
		if err != nil || info.Mode().Perm() != 0500 || int64(len(body)) != file.Artifact.Size || contracts.Hash(body) != file.Artifact.Digest {
			t.Fatal("deployed target was not verified/0500", err)
		}
	}
	for _, file := range cfg.Metadata {
		want, _ := base64.StdEncoding.DecodeString(file.Body)
		got, err := os.ReadFile(filepath.Join(cfg.MetadataDirectory, file.Name))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatal("deployment metadata changed", file.Name, err)
		}
	}
	entries, err := os.ReadDir(cfg.MetadataDirectory)
	if err != nil || len(entries) != len(cfg.Metadata)+len(cfg.Executables) {
		t.Fatal("unallocated physical deployment files", err)
	}
}

func TestNotebookLiteralDeploymentRejectsForeignAndCorruptSourcesOrTargets(t *testing.T) {
	for _, mode := range []string{"source-truncated", "source-hash", "source-symlink", "source-directory", "target-partial", "target-hash", "target-mode", "target-symlink", "target-directory", "foreign-name", "metadata-mismatch", "budget-short", "artifact-bound"} {
		t.Run(mode, func(t *testing.T) {
			cfg := deploymentFixture(t)
			file := cfg.Executables[0]
			original, err := os.ReadFile(file.Source)
			if err != nil {
				t.Fatal(err)
			}
			target := filepath.Join(cfg.MetadataDirectory, file.Name)
			if strings.HasPrefix(mode, "target-") || mode == "foreign-name" || mode == "metadata-mismatch" {
				if err = os.Mkdir(cfg.MetadataDirectory, 0700); err != nil {
					t.Fatal(err)
				}
			}
			switch mode {
			case "source-truncated":
				err = os.WriteFile(file.Source, original[:1], 0600)
			case "source-hash":
				err = os.WriteFile(file.Source, bytes.Repeat([]byte("x"), len(original)), 0600)
			case "source-symlink":
				err = os.Remove(file.Source)
				if err == nil {
					err = os.Symlink(cfg.Artifacts[1].Path, file.Source)
				}
			case "source-directory":
				err = os.Remove(file.Source)
				if err == nil {
					err = os.Mkdir(file.Source, 0700)
				}
			case "target-partial":
				err = os.WriteFile(target, original[:1], 0500)
			case "target-hash":
				err = os.WriteFile(target, bytes.Repeat([]byte("x"), len(original)), 0500)
			case "target-mode":
				err = os.WriteFile(target, original, 0600)
			case "target-symlink":
				err = os.Symlink(file.Source, target)
			case "target-directory":
				err = os.Mkdir(target, 0700)
			case "foreign-name":
				err = os.WriteFile(filepath.Join(cfg.MetadataDirectory, "foreign"), []byte("preserved"), 0600)
			case "metadata-mismatch":
				err = os.WriteFile(filepath.Join(cfg.MetadataDirectory, "approved-runtimes.json"), []byte("foreign"), 0600)
			case "budget-short":
				cfg.DeploymentBudgetBytes = notebookPhysicalBytes(t, cfg) - 1
			case "artifact-bound":
				cfg.MaxArtifactBytes = file.Artifact.Size - 1
			}
			if err != nil {
				t.Fatal(err)
			}
			var before os.FileInfo
			if strings.HasPrefix(mode, "target-") {
				before, err = os.Lstat(target)
				if err != nil {
					t.Fatal(err)
				}
			}
			output, err := runDeploymentHelper(t, cfg, "reject")
			if err == nil {
				t.Fatalf("invalid deployment accepted: %s\n%s", mode, output)
			}
			if before != nil {
				after, e := os.Lstat(target)
				if e != nil || !os.SameFile(before, after) || before.Size() != after.Size() || before.Mode() != after.Mode() {
					t.Fatal("existing target replaced/modified", e)
				}
			}
			if mode == "budget-short" || mode == "artifact-bound" {
				if _, e := os.Stat(cfg.MetadataDirectory); !os.IsNotExist(e) {
					t.Fatal("allocation denial wrote deployment bytes", e)
				}
			}
		})
	}
}

func TestNotebookLiteralCopyAndSyncFailuresRetainOriginalAllocation(t *testing.T) {
	for _, mode := range []string{"partial-copy", "fsync-retry"} {
		t.Run(mode, func(t *testing.T) {
			cfg := deploymentFixture(t)
			allocated := notebookPhysicalBytes(t, cfg)
			output, err := runDeploymentHelper(t, cfg, mode)
			if err != nil {
				t.Fatalf("deployment fault retention: %v\n%s", err, output)
			}
			if notebookPhysicalBytes(t, cfg) != allocated {
				t.Fatal("failed copy refunded the original allocation")
			}
		})
	}
}
