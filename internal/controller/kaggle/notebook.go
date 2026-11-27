package kaggle

import (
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
type TrustedBootstrapSpec struct {
	Input               ProvisionedCPUInput
	SubmissionKey       string
	InputRoot           string
	AgentPath           string
	AgentArtifact       contracts.Artifact
	AgentVersion        string
	Runtimes            []agent.FiniteRuntimeBinding
	PrivateRoot         string
	SavedWorkingRoot    string
	PublicationRoot     string
	MetadataDirectory   string
	MetadataBudgetBytes int64
	MaxArtifactBytes    int64
}
type notebookArtifact struct {
	Path       string             `json:"path"`
	Artifact   contracts.Artifact `json:"artifact"`
	Executable bool               `json:"executable"`
}
type notebookMetadata struct {
	Name string `json:"name"`
	Body string `json:"body"`
}
type notebookConfiguration struct {
	Input               Ref                `json:"input"`
	InputRoot           string             `json:"input_root"`
	AgentPath           string             `json:"agent_path"`
	AgentVersion        string             `json:"agent_version"`
	ProfileDigest       string             `json:"profile_digest"`
	InputManifestDigest string             `json:"input_manifest_digest"`
	Artifacts           []notebookArtifact `json:"artifacts"`
	PrivateRoot         string             `json:"private_root"`
	SavedWorkingRoot    string             `json:"saved_working_root"`
	PublicationRoot     string             `json:"publication_root"`
	MetadataDirectory   string             `json:"metadata_directory"`
	MetadataBudgetBytes int64              `json:"metadata_budget_bytes"`
	Metadata            []notebookMetadata `json:"metadata"`
	Worker              string             `json:"worker"`
	Session             string             `json:"session"`
	Host                string             `json:"host"`
	WorkersPerSession   int                `json:"workers_per_session"`
	MaxArtifactBytes    int64              `json:"max_artifact_bytes"`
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
	binding.PublicationPrefix, err = CPUOutputPrefix(spec.SavedWorkingRoot, spec.PublicationRoot)
	if err != nil {
		return empty, err
	}
	if spec.MetadataBudgetBytes < 1 || spec.MetadataBudgetBytes > b.Members[0].Work.Budget.Approval.Baseline.SpoolBytes {
		return fail("metadata storage requires an explicit portion of the upfront baseline")
	}
	cfg := notebookConfiguration{Input: spec.Input.Ref, InputRoot: spec.InputRoot, AgentPath: spec.AgentPath, AgentVersion: spec.AgentVersion, ProfileDigest: binding.ProfileDigest, InputManifestDigest: binding.InputManifestDigest, PrivateRoot: spec.PrivateRoot, SavedWorkingRoot: spec.SavedWorkingRoot, PublicationRoot: spec.PublicationRoot, MetadataDirectory: spec.MetadataDirectory, MetadataBudgetBytes: spec.MetadataBudgetBytes, Worker: b.WorkerID, Session: b.SessionID, Host: b.HostID, WorkersPerSession: plan.WorkersPerSession, MaxArtifactBytes: spec.MaxArtifactBytes}
	paths := map[string]contracts.Artifact{}
	add := func(p string, a contracts.Artifact, executable bool) error {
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
			if executable {
				for i := range cfg.Artifacts {
					if cfg.Artifacts[i].Path == p {
						cfg.Artifacts[i].Executable = true
					}
				}
			}
			return nil
		}
		paths[p] = a
		cfg.Artifacts = append(cfg.Artifacts, notebookArtifact{p, a, executable})
		return nil
	}
	if err := add(spec.AgentPath, spec.AgentArtifact, true); err != nil {
		return empty, err
	}
	for _, a := range b.Blobs {
		if err := add(path.Join(spec.InputRoot, "blobs", a.Digest), a, false); err != nil {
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
		if err := add(binding.Argv[0], ref.Executable, true); err != nil {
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
			if err := add(p, a, false); err != nil {
				return empty, err
			}
		}
		bindings = append(bindings, *binding)
	}
	metadataValues := []struct {
		name  string
		value any
	}{{"sealed-bundle.json", envelope}, {"approved-profile.json", b.KaggleCPU.Profile}, {"approved-runtimes.json", bindings}, {"input-manifest.json", spec.Input.Inventory}}
	var metadataBytes int64
	for _, file := range metadataValues {
		body, err := json.Marshal(file.value)
		if err != nil {
			return empty, err
		}
		if len(body) > contracts.MaxMetadataBytes || int64(len(body)) > spec.MetadataBudgetBytes-metadataBytes {
			return fail("embedded configuration exceeds the baseline metadata budget")
		}
		metadataBytes += int64(len(body))
		cfg.Metadata = append(cfg.Metadata, notebookMetadata{file.name, base64.StdEncoding.EncodeToString(body)})
	}
	encoded, err := json.Marshal(cfg)
	if err != nil {
		return empty, err
	}
	// The shared binder measures the complete UTF-8 text INCLUDING its one stamp.
	return BindCPUPreparedSource(binding, notebookPrefix+base64.StdEncoding.EncodeToString(encoded)+notebookSuffix)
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

const notebookPrefix = `# Hermes fixed finite CPU bootstrap. Source only; no attachment/readiness proof.
import base64, hashlib, json, os, pathlib, stat, subprocess, sys
CONFIG = json.loads(base64.b64decode("`

const notebookSuffix = `"))
# No Kaggle-account or controller credentials are supplied or inherited by children.
ENV = {"PATH": "/usr/bin:/bin", "LANG": "C", "LC_ALL": "C"}
os.environ.clear()
os.environ.update(ENV)

` + notebookDirectories + `
input_root = directory(CONFIG["input_root"])
saved_root = directory(CONFIG["saved_working_root"])
# Only these exact trusted leaf roots may be created. No parent creation,
# fallback locations, permission changes or private/saved mirroring.
metadata_root = writable_directory(CONFIG["metadata_directory"])
private_root = writable_directory(CONFIG["private_root"])
publication_root = writable_directory(CONFIG["publication_root"])

for item in CONFIG["artifacts"]:
    name, ref = item["path"], item["artifact"]
    p = pathlib.Path(name)
    if p.is_symlink() or str(p.resolve()) != name:
        raise RuntimeError("mounted artifact path changed")
    fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size != ref["size"]:
            raise RuntimeError("mounted artifact size/type mismatch")
        digest, remaining = hashlib.sha256(), ref["size"]
        while remaining:
            part = stream.read(min(65536, remaining))
            if not part:
                raise RuntimeError("mounted artifact truncated")
            digest.update(part)
            remaining -= len(part)
        if stream.read(1) or digest.hexdigest() != ref["digest"]:
            raise RuntimeError("mounted artifact digest mismatch")
    if item["executable"] and not os.access(name, os.X_OK):
        raise RuntimeError("prequalified executable permission unavailable")

if not sys.platform.startswith("linux"):
    raise RuntimeError("fixed CPU bootstrap requires Linux")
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

# These bounded files are deployment config covered by an explicit PORTION of
# the baseline, outside SDK roots. No payload or runtime copy is written.
allowed_metadata = {file["name"] for file in CONFIG["metadata"]}
for count, existing in enumerate(metadata_root.iterdir(), 1):
    if count > len(allowed_metadata) or existing.name not in allowed_metadata:
        raise RuntimeError("metadata directory is not dedicated/exclusive")
for file in CONFIG["metadata"]:
    body = base64.b64decode(file["body"], validate=True)
    if file["name"] == "approved-profile.json" and hashlib.sha256(body).hexdigest() != CONFIG["profile_digest"]:
        raise RuntimeError("approved profile digest mismatch")
    if file["name"] == "input-manifest.json" and hashlib.sha256(body).hexdigest() != CONFIG["input_manifest_digest"]:
        raise RuntimeError("authorized input manifest digest mismatch")
    name = metadata_root / file["name"]
    try:
        fd = os.open(str(name), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        fd = os.open(str(name), os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb") as previous:
            info = os.fstat(previous.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size != len(body) or previous.read(len(body) + 1) != body:
                raise RuntimeError("existing bootstrap metadata differs")
    else:
        with os.fdopen(fd, "wb") as stream:
            stream.write(body)
            stream.flush()
            os.fsync(stream.fileno())
fd = os.open(str(metadata_root), os.O_RDONLY | os.O_DIRECTORY)
try:
    os.fsync(fd)
finally:
    os.close(fd)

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
