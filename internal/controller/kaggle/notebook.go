package kaggle

import (
	"bytes"
	"compress/zlib"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"

	"hermes/internal/agent"
	"hermes/internal/contracts"
)

// MaxNotebookSourceBytes bounds the entire UTF-8 source, including embedded
// metadata and encoding overhead. It is a local source limit, not a claim about
// a provider's maximum or an authorization to upload anything.
const MaxNotebookSourceBytes = MaxPreparedSourceBytes

// TrustedBootstrapSpec is upfront deployment configuration. No plan request may
// select these paths, executable bindings or artifact limits. Dataset readiness,
// mount/version attachment and executable permissions require independent
// qualification; a rendered source or matching bytes establishes none of them.
// Input/saved roots and writable-root parents must already exist. The bootstrap
// may create only the configured private, metadata and publication leaf roots.
// AgentPath and runtime argv[0] identify mounted source bytes. Executable copies
// and the four metadata files share one explicit sealed-baseline allocation.
type TrustedBootstrapSpec struct {
	Input                 ProvisionedCPUInput
	SubmissionKey         string
	InputRoot             string
	AgentPath             string
	AgentArtifact         contracts.Artifact
	AgentVersion          string
	Runtimes              []agent.FiniteRuntimeBinding
	PrivateRoot           string
	SavedWorkingRoot      string
	PublicationRoot       string
	MetadataDirectory     string
	DeploymentBudgetBytes int64
	MaxArtifactBytes      int64
	// Explicit deployment approval for these exact agent bytes, never inferred
	// from AgentVersion or an application/scientific bundle field.
	MemoryDiagnosticsVersion int `json:"memory_diagnostics_version,omitempty"`
}
type notebookArtifact struct {
	Path     string             `json:"path"`
	Artifact contracts.Artifact `json:"artifact"`
}
type notebookExecutable struct {
	Source   string             `json:"source"`
	Name     string             `json:"name"`
	Artifact contracts.Artifact `json:"artifact"`
}
type notebookMetadata struct {
	Name string `json:"name"`
	Body string `json:"body"`
}
type notebookConfiguration struct {
	Input                    Ref                  `json:"input"`
	InputRoot                string               `json:"input_root"`
	AgentPath                string               `json:"agent_path"`
	AgentVersion             string               `json:"agent_version"`
	ProfileDigest            string               `json:"profile_digest"`
	InputManifestDigest      string               `json:"input_manifest_digest"`
	Artifacts                []notebookArtifact   `json:"artifacts"`
	PrivateRoot              string               `json:"private_root"`
	SavedWorkingRoot         string               `json:"saved_working_root"`
	PublicationRoot          string               `json:"publication_root"`
	MetadataDirectory        string               `json:"metadata_directory"`
	DeploymentBudgetBytes    int64                `json:"deployment_budget_bytes"`
	Executables              []notebookExecutable `json:"executables"`
	Metadata                 []notebookMetadata   `json:"metadata"`
	Worker                   string               `json:"worker"`
	Session                  string               `json:"session"`
	Host                     string               `json:"host"`
	WorkersPerSession        int                  `json:"workers_per_session"`
	MaxArtifactBytes         int64                `json:"max_artifact_bytes"`
	MemoryDiagnosticsVersion int                  `json:"memory_diagnostics_version,omitempty"`
}

func notebookAbsolute(value string) bool {
	return path.IsAbs(value) && value != "/" && path.Clean(value) == value && !strings.ContainsAny(value, "\x00\r\n\\")
}
func notebookWithin(parent, child string) bool {
	return child == parent || strings.HasPrefix(child, parent+"/")
}
func notebookDisjoint(a, b string) bool { return !notebookWithin(a, b) && !notebookWithin(b, a) }

// GenerateNotebook constructs source only. It never executes Python, queries a
// provider, reads deployment bytes or writes files. The source invokes the
// existing finite-run once; there is no new worker loop or numerical executor.
func GenerateNotebook(plan StagePlan, spec TrustedBootstrapSpec) (PreparedSource, error) {
	var empty PreparedSource
	fail := func(reason string) (PreparedSource, error) {
		return empty, fmt.Errorf("unsupported notebook bootstrap: %s", reason)
	}
	if spec.MemoryDiagnosticsVersion != 0 && spec.MemoryDiagnosticsVersion != contracts.MemoryDiagnosticsVersion {
		return fail("unsupported memory diagnostics version")
	}
	if spec.SubmissionKey == "" || len(spec.SubmissionKey) > 256 || strings.ContainsAny(spec.SubmissionKey, "\x00\r\n") {
		return fail("explicit trusted submission key required")
	}
	binding, err := CPUInputBinding(plan, spec.Input, spec.SubmissionKey)
	if err != nil {
		return empty, err
	}
	envelope := plan.Bundle
	b := envelope.Bundle
	identity := (contracts.KaggleCPUPlanRequest{BundleID: b.BundleID}).Identity()
	if b.KaggleCPU == nil || b.KaggleCPU.OwnerID != identity.OwnerID || b.WorkerID != identity.WorkerID || b.SessionID != identity.SessionID || b.HostID != identity.HostID {
		return fail("owner-derived sealed identities required")
	}
	if b.KaggleCPU == nil || plan.Key == "" || len(plan.Key) > 256 || plan.WorkersPerSession < 1 || plan.WorkersPerSession > contracts.MaxFiniteMembers || plan.WorkersPerSession > b.Members[0].Work.Budget.Approval.MaxAssignments {
		return fail("fixed CPU plan and explicit worker bound required")
	}
	if err := spec.AgentArtifact.Validate(); err != nil {
		return empty, err
	}
	if spec.AgentArtifact.Size < 1 || spec.AgentVersion == "" || len(spec.AgentVersion) > 256 || strings.ContainsRune(spec.AgentVersion, 0) || spec.MaxArtifactBytes < 1 || spec.MaxArtifactBytes == 1<<63-1 {
		return fail("explicit agent/build/artifact bounds required")
	}
	for _, p := range []string{spec.InputRoot, spec.AgentPath, spec.PrivateRoot, spec.SavedWorkingRoot, spec.PublicationRoot, spec.MetadataDirectory} {
		if !notebookAbsolute(p) {
			return fail("canonical absolute deployment paths required")
		}
	}
	if !notebookWithin(spec.InputRoot, spec.AgentPath) || spec.AgentPath == spec.InputRoot || spec.PublicationRoot == spec.SavedWorkingRoot || !notebookWithin(spec.SavedWorkingRoot, spec.PublicationRoot) || !notebookDisjoint(spec.PrivateRoot, spec.SavedWorkingRoot) || !notebookDisjoint(spec.InputRoot, spec.PrivateRoot) || !notebookDisjoint(spec.InputRoot, spec.SavedWorkingRoot) {
		return fail("private/input/saved/publication roots overlap")
	}
	for _, root := range []string{spec.InputRoot, spec.PrivateRoot, spec.SavedWorkingRoot} {
		if !notebookDisjoint(root, spec.MetadataDirectory) {
			return fail("metadata directory must be separately baseline-provisioned")
		}
	}
	binding.MemoryDiagnosticsVersion = spec.MemoryDiagnosticsVersion
	binding.PublicationPrefix, err = CPUOutputPrefix(spec.SavedWorkingRoot, spec.PublicationRoot)
	if err != nil {
		return empty, err
	}
	if spec.DeploymentBudgetBytes < 1 || spec.DeploymentBudgetBytes > b.Members[0].Work.Budget.Approval.Baseline.SpoolBytes {
		return fail("deployment storage requires an explicit portion of the upfront baseline")
	}
	cfg := notebookConfiguration{Input: spec.Input.Ref, InputRoot: spec.InputRoot, AgentVersion: spec.AgentVersion, ProfileDigest: binding.ProfileDigest, InputManifestDigest: binding.InputManifestDigest, PrivateRoot: spec.PrivateRoot, SavedWorkingRoot: spec.SavedWorkingRoot, PublicationRoot: spec.PublicationRoot, MetadataDirectory: spec.MetadataDirectory, DeploymentBudgetBytes: spec.DeploymentBudgetBytes, Worker: b.WorkerID, Session: b.SessionID, Host: b.HostID, WorkersPerSession: plan.WorkersPerSession, MaxArtifactBytes: spec.MaxArtifactBytes}
	cfg.MemoryDiagnosticsVersion = spec.MemoryDiagnosticsVersion
	paths := map[string]contracts.Artifact{}
	add := func(p string, a contracts.Artifact) error {
		if err := a.Validate(); err != nil {
			return err
		}
		if !notebookAbsolute(p) || !notebookWithin(spec.InputRoot, p) || p == spec.InputRoot {
			return errors.New("mounted artifact outside explicit input root")
		}
		if old, ok := paths[p]; ok {
			if old != a {
				return errors.New("conflicting mounted artifact identity")
			}
			return nil
		}
		paths[p] = a
		cfg.Artifacts = append(cfg.Artifacts, notebookArtifact{p, a})
		return nil
	}
	// A destination is one physical copy, even when two executable roles share
	// its content. The entire deployment allocation is held before any writes.
	installed := map[string]contracts.Artifact{}
	var deploymentBytes int64
	deploy := func(source string, artifact contracts.Artifact) (string, error) {
		if err := add(source, artifact); err != nil {
			return "", err
		}
		name := "exec-" + artifact.Digest
		if prior, ok := installed[name]; ok {
			if prior.Digest != artifact.Digest || prior.Size != artifact.Size {
				return "", errors.New("conflicting executable destination")
			}
			return path.Join(spec.MetadataDirectory, name), nil
		}
		if artifact.Size < 1 || artifact.Size > spec.MaxArtifactBytes || artifact.Size > spec.DeploymentBudgetBytes-deploymentBytes {
			return "", errors.New("executable exceeds deployment allocation or artifact limit")
		}
		deploymentBytes += artifact.Size
		installed[name] = artifact
		cfg.Executables = append(cfg.Executables, notebookExecutable{Source: source, Name: name, Artifact: artifact})
		return path.Join(spec.MetadataDirectory, name), nil
	}
	cfg.AgentPath, err = deploy(spec.AgentPath, spec.AgentArtifact)
	if err != nil {
		return empty, err
	}
	for _, a := range b.Blobs {
		if err := add(path.Join(spec.InputRoot, "blobs", a.Digest), a); err != nil {
			return empty, err
		}
	}
	if len(spec.Runtimes) != len(b.RuntimeRefs) {
		return fail("exact approved local runtime bindings required")
	}
	bindings := make([]agent.FiniteRuntimeBinding, 0, len(b.RuntimeRefs))
	for _, ref := range b.RuntimeRefs {
		var binding *agent.FiniteRuntimeBinding
		for i := range spec.Runtimes {
			candidate := &spec.Runtimes[i]
			if candidate.Reference.Runtime == ref.Runtime {
				if binding != nil {
					return fail("ambiguous local runtime binding")
				}
				binding = candidate
			}
		}
		if binding == nil || len(binding.Argv) == 0 {
			return fail("missing approved runtime argv")
		}
		actual, _ := contracts.Digest(binding.Reference)
		expected, _ := contracts.Digest(ref)
		if actual != expected {
			return fail("local runtime reference changed")
		}
		argvBytes := 0
		if len(binding.Argv) > contracts.MaxUnits {
			return fail("approved argv exceeds source bound")
		}
		for _, arg := range binding.Argv {
			if strings.ContainsRune(arg, 0) || len(arg) > MaxPreparedSourceBytes-argvBytes {
				return fail("approved argv exceeds source bound or contains NUL")
			}
			argvBytes += len(arg)
		}
		deployedPath, err := deploy(binding.Argv[0], ref.Executable)
		if err != nil {
			return empty, err
		}
		if len(binding.SupportPaths) != len(ref.Support) {
			return fail("support paths must name exactly the declared support artifacts")
		}
		for _, a := range ref.Support {
			p, ok := binding.SupportPaths[a.Digest]
			if !ok {
				return fail("missing approved support path")
			}
			if err := add(p, a); err != nil {
				return empty, err
			}
		}
		local := *binding
		local.Argv = append([]string(nil), binding.Argv...)
		local.Argv[0] = deployedPath
		bindings = append(bindings, local)
	}
	metadataValues := []struct {
		name  string
		value any
	}{{"sealed-bundle.json", envelope}, {"approved-profile.json", b.KaggleCPU.Profile}, {"approved-runtimes.json", bindings}, {"input-manifest.json", spec.Input.Inventory}}
	for _, file := range metadataValues {
		body, err := json.Marshal(file.value)
		if err != nil {
			return empty, err
		}
		if len(body) > contracts.MaxMetadataBytes || int64(len(body)) > spec.MaxArtifactBytes || int64(len(body)) > spec.DeploymentBudgetBytes-deploymentBytes {
			return fail("configuration and executables exceed the baseline deployment budget")
		}
		deploymentBytes += int64(len(body))
		cfg.Metadata = append(cfg.Metadata, notebookMetadata{file.name, base64.StdEncoding.EncodeToString(body)})
	}
	encoded, err := json.Marshal(cfg)
	if err != nil {
		return empty, err
	}
	// Compact only the opaque transport representation. The four metadata files
	// retain their exact bytes, hashes and deployment bounds after decoding.
	var compact bytes.Buffer
	writer := zlib.NewWriter(&compact)
	if _, err := writer.Write(encoded); err != nil {
		return empty, err
	}
	if err := writer.Close(); err != nil {
		return empty, err
	}
	// The shared binder still bounds complete stamped source, not decoded size.
	// Preserve every legacy source byte in mode zero, including the literal
	// suffix. Only explicitly approved future v1 sources add the agent flag.
	suffix := notebookSuffix
	if spec.MemoryDiagnosticsVersion == contracts.MemoryDiagnosticsVersion {
		suffix = strings.Replace(suffix, "# One finite batch only.", "command.extend([\"--memory-diagnostics-version\", str(CONFIG[\"memory_diagnostics_version\"])])\n# One finite batch only.", 1)
	}
	return BindCPUPreparedSource(binding, notebookPrefix+base64.StdEncoding.EncodeToString(compact.Bytes())+suffix)
}

// Shared literally with the bootstrap so directory behavior can be exercised
// without executing an agent or an application.
const notebookDirectories = `def directory(name):
    p = pathlib.Path(name)
    if not p.is_dir() or p.is_symlink() or str(p.resolve()) != name:
        raise RuntimeError("prequalified real directory unavailable")
    return p

def writable_directory(name):
    p = pathlib.Path(name)
    directory(str(p.parent))
    try:
        p.mkdir(mode=0o700)
    except FileExistsError:
        pass
    return directory(name)
`

// Literal filesystem-only deployment helper; tests never invoke an agent/app.
const notebookDeployment = `def open_regular(name):
    p = pathlib.Path(name)
    if p.is_symlink() or str(p.resolve()) != name:
        raise RuntimeError("artifact path changed")
    return os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)

def write_all(fd, body):
    remaining = memoryview(body)
    while remaining:
        count = os.write(fd, remaining)
        if count <= 0:
            raise RuntimeError("short deployment write")
        remaining = remaining[count:]

def verify_artifact(fd, ref, destination=None, mode=None):
    info = os.fstat(fd)
    if (not stat.S_ISREG(info.st_mode) or info.st_size != ref["size"] or
            (mode is not None and stat.S_IMODE(info.st_mode) != mode)):
        raise RuntimeError("artifact size/type/mode mismatch")
    digest, remaining = hashlib.sha256(), ref["size"]
    while remaining:
        body = os.read(fd, min(65536, remaining))
        if not body:
            raise RuntimeError("artifact truncated")
        digest.update(body)
        remaining -= len(body)
        if destination is not None:
            write_all(destination, body)
    if os.read(fd, 1) or digest.hexdigest() != ref["digest"]:
        raise RuntimeError("artifact digest mismatch")

def verify_metadata(fd, body):
    info = os.fstat(fd)
    if (not stat.S_ISREG(info.st_mode) or info.st_size != len(body) or
            stat.S_IMODE(info.st_mode) != 0o600 or os.read(fd, len(body) + 1) != body):
        raise RuntimeError("existing deployment metadata differs")

def prepare_deployment(config):
    budget, maximum = config["deployment_budget_bytes"], config["max_artifact_bytes"]
    if (type(budget) is not int or type(maximum) is not int or
            not 0 < budget < 2**63 or not 0 < maximum < 2**63):
        raise RuntimeError("invalid deployment allocation")
    metadata_names = {"sealed-bundle.json", "approved-profile.json",
                      "approved-runtimes.json", "input-manifest.json"}
    metadata, executables, total = {}, {}, 0
    for file in config["metadata"]:
        name = file["name"]
        if name not in metadata_names or name in metadata:
            raise RuntimeError("invalid deployment metadata names")
        body = base64.b64decode(file["body"], validate=True)
        if len(body) > min(1 << 20, maximum):
            raise RuntimeError("deployment metadata exceeds file bound")
        if name == "approved-profile.json" and hashlib.sha256(body).hexdigest() != config["profile_digest"]:
            raise RuntimeError("approved profile digest mismatch")
        if name == "input-manifest.json" and hashlib.sha256(body).hexdigest() != config["input_manifest_digest"]:
            raise RuntimeError("authorized input manifest digest mismatch")
        metadata[name] = body
        total += len(body)
    if set(metadata) != metadata_names:
        raise RuntimeError("missing deployment metadata")
    for file in config["executables"]:
        name, ref = file["name"], file["artifact"]
        if (name != "exec-" + ref["digest"] or len(ref["digest"]) != 64 or
                any(c not in "0123456789abcdef" for c in ref["digest"]) or
                name in executables or not 0 < ref["size"] <= maximum):
            raise RuntimeError("invalid deployment executable")
        executables[name] = file
        total += ref["size"]
    # The original sealed baseline portion remains fully allocated even if a
    # later copy fails. No extra pending file, replacement, refund or ledger.
    if not executables or total > budget:
        raise RuntimeError("deployment exceeds baseline allocation")
    root = writable_directory(config["metadata_directory"])
    allowed = set(metadata) | set(executables)
    for count, existing in enumerate(root.iterdir(), 1):
        if count > len(allowed) or existing.name not in allowed:
            raise RuntimeError("deployment directory is not dedicated/exclusive")
        # Refuse corrupt/oversized retained files BEFORE any new copy consumes
        # this same allocation. Known names alone do not authorize their bytes.
        fd = open_regular(str(existing))
        try:
            if existing.name in executables:
                verify_artifact(fd, executables[existing.name]["artifact"], mode=0o500)
            else:
                verify_metadata(fd, metadata[existing.name])
            os.fsync(fd)
        finally:
            os.close(fd)
    sources = {}
    needed = {file["source"] for file in executables.values()}
    try:
        # All declared mounted sources are verified; source executable mode is
        # irrelevant. Held executable-source FDs are reused for their copies.
        for item in config["artifacts"]:
            name, ref = item["path"], item["artifact"]
            fd = open_regular(name)
            try:
                verify_artifact(fd, ref)
                if name in needed:
                    if name in sources:
                        raise RuntimeError("duplicate executable source")
                    sources[name] = fd
                    fd = None
            finally:
                if fd is not None:
                    os.close(fd)
        if set(sources) != needed:
            raise RuntimeError("undeclared executable source")
        for name, file in executables.items():
            ref, target = file["artifact"], str(root / name)
            try:
                destination = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o500)
            except FileExistsError:
                destination = open_regular(target)
                try:
                    verify_artifact(destination, ref, mode=0o500)
                    os.fsync(destination)
                finally:
                    os.close(destination)
            else:
                try:
                    source = sources[file["source"]]
                    os.lseek(source, 0, os.SEEK_SET)
                    verify_artifact(source, ref, destination=destination)
                    if stat.S_IMODE(os.fstat(destination).st_mode) != 0o500:
                        raise RuntimeError("deployed executable mode mismatch")
                    os.fsync(destination)
                finally:
                    os.close(destination)
        for name, body in metadata.items():
            target = str(root / name)
            try:
                fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
            except FileExistsError:
                fd = open_regular(target)
                try:
                    verify_metadata(fd, body)
                    os.fsync(fd)
                finally:
                    os.close(fd)
            else:
                try:
                    write_all(fd, body)
                    if stat.S_IMODE(os.fstat(fd).st_mode) != 0o600:
                        raise RuntimeError("deployment metadata mode mismatch")
                    os.fsync(fd)
                finally:
                    os.close(fd)
        directory_fd = os.open(str(root), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
        return root
    finally:
        for fd in sources.values():
            os.close(fd)
`

const notebookPrefix = `# Hermes fixed finite CPU bootstrap. Source only; no attachment/readiness proof.
import base64, hashlib, json, os, pathlib, stat, subprocess, sys, zlib
CONFIG = json.loads(zlib.decompress(base64.b64decode("`

const notebookSuffix = `")))
# No Kaggle-account or controller credentials are supplied or inherited by children.
ENV = {"PATH": "/usr/bin:/bin", "LANG": "C", "LC_ALL": "C"}
os.environ.clear()
os.environ.update(ENV)

` + notebookDirectories + notebookDeployment + `
input_root = directory(CONFIG["input_root"])
saved_root = directory(CONFIG["saved_working_root"])
if not sys.platform.startswith("linux"):
    raise RuntimeError("fixed CPU bootstrap requires Linux")
# This complete, preallocated deployment succeeds before any executable runs.
metadata_root = prepare_deployment(CONFIG)
private_root = writable_directory(CONFIG["private_root"])
publication_root = writable_directory(CONFIG["publication_root"])
# Approved immutable agent bytes supply metadata; no child application is started.
build = subprocess.run([CONFIG["agent_path"], "--version"], env=ENV,
                       stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=True)
if len(build.stdout) > 65536:
    raise RuntimeError("agent build metadata exceeds protocol bound")
info = json.loads(build.stdout)
if (info.get("schema_version") != 1 or info.get("protocol_version") != 1 or
    info.get("goos") != "linux" or info.get("goarch") != "amd64" or
    info.get("isa_baseline") != "v1" or info.get("cgo_enabled") != "0" or
    info.get("version") != CONFIG["agent_version"]):
    raise RuntimeError("approved agent build metadata mismatch")

command = [CONFIG["agent_path"], "finite-run",
    "--root", str(private_root), "--bundle", str(input_root),
    "--bundle-metadata", str(metadata_root / "sealed-bundle.json"),
    "--approved-runtimes", str(metadata_root / "approved-runtimes.json"),
    "--approved-kaggle-cpu-profile", str(metadata_root / "approved-profile.json"),
    "--publication-root", str(publication_root),
    "--worker", CONFIG["worker"], "--session", CONFIG["session"],
    "--host-id", CONFIG["host"], "--max-concurrent", str(CONFIG["workers_per_session"]),
    "--max-artifact-bytes", str(CONFIG["max_artifact_bytes"])]
# One finite batch only. The SDK alone publishes genuine partial/final evidence.
result = subprocess.run(command, env=ENV, cwd=str(private_root), check=False)
if result.returncode != 0:
    raise RuntimeError("finite-run failed; retain its compact evidence and original bounds")
`
