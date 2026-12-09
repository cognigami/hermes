package kaggle

import (
	"bytes"
	"compress/zlib"
	"encoding/base64"
	"encoding/json"
	"io"
	"math/rand"
	"path"
	"strings"
	"testing"
	"time"

	"hermes/internal/agent"
	"hermes/internal/contracts"
)

func nbFixture(t *testing.T) (StagePlan, TrustedBootstrapSpec) {
	t.Helper()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	request := contracts.KaggleCPUPlanRequest{SchemaVersion: 1, RequestID: "plan", BundleID: "notebook-batch", MemberLimit: 1, StopNewUnitsAt: now.Add(time.Minute), TerminateAt: now.Add(2 * time.Minute), HandoffDeadline: now.Add(3 * time.Minute)}
	identity := request.Identity()
	artifact := func(data string) contracts.Artifact {
		return contracts.Artifact{Digest: contracts.Hash([]byte(data)), Size: int64(len(data)), MediaType: "application/octet-stream"}
	}
	input, exe, support := artifact("supplied numerical input"), artifact("prequalified executable bytes"), artifact("prequalified support bytes")
	unit := contracts.Unit{SchemaVersion: 1, UnitID: "unit", SpecDigest: contracts.Hash([]byte("immutable numerical spec")), Inputs: []contracts.Artifact{input}, Operation: "synthetic-v1", Runtime: "synthetic-v1", Validator: "synthetic-v1"}
	unitRef := contracts.UnitRef{UnitID: unit.UnitID, SpecDigest: unit.SpecDigest}
	pkg := contracts.Package{SchemaVersion: 1, PackageID: "package", Units: []contracts.UnitRef{unitRef}}
	packageDigest, _ := contracts.Digest(pkg)
	allocation := contracts.Allocation{Resources: contracts.ResourceVector{CPUMilli: 1000, MemoryBytes: 64 << 20, SpoolBytes: 8 << 20}}
	assignment := contracts.Assignment{SchemaVersion: 1, AssignmentID: "assignment", RunID: "run", WorkerID: identity.WorkerID, SessionID: identity.SessionID, PackageDigest: packageDigest, Units: []contracts.UnitRef{unitRef}, Runtime: unit.Runtime, Profile: "small", PolicyRevision: 1, Allocation: allocation, StopNewUnitsAt: request.StopNewUnitsAt, TerminateAt: request.TerminateAt, HandoffDeadline: request.HandoffDeadline}
	assignmentDigest, _ := contracts.Digest(assignment)
	budget := contracts.HostBudget{SchemaVersion: 1, PolicyRevision: 1, Approval: contracts.HostApproval{HostID: identity.HostID, WorkerID: identity.WorkerID, Limits: contracts.ResourceVector{CPUMilli: 2000, MemoryBytes: 512 << 20, SpoolBytes: 64 << 20}, Baseline: contracts.ResourceVector{CPUMilli: 100, MemoryBytes: 32 << 20, SpoolBytes: 8 << 20}, MaxAssignments: 2}, Profiles: []contracts.ResourceProfile{{ID: "small", Conservative: true, Allocation: allocation}}}
	profile := contracts.KaggleCPUProfile{SchemaVersion: 1, ID: "known-four-core", Revision: 1, Capacity: contracts.ResourceVector{CPUMilli: 4000, MemoryBytes: 1 << 30, SpoolBytes: 128 << 20}, MaxSessionSeconds: 600, GOARCH: "amd64", ISABaseline: "v1"}
	ref := contracts.FiniteRuntimeRef{Runtime: unit.Runtime, GOOS: "linux", GOARCH: "amd64", ISABaseline: "v1", Executable: exe, Support: []contracts.Artifact{support}}
	bundle := contracts.FiniteBundle{SchemaVersion: 1, BundleID: request.BundleID, WorkerID: identity.WorkerID, SessionID: identity.SessionID, HostID: identity.HostID, ExportRevision: 1, Members: []contracts.FiniteMember{{AssignmentDigest: assignmentDigest, Work: contracts.Work{SchemaVersion: 1, Assignment: &assignment, Package: &pkg, Units: []contracts.Unit{unit}, Budget: &budget}}}, RuntimeRefs: []contracts.FiniteRuntimeRef{ref}, Blobs: []contracts.Artifact{input, exe, support}, KaggleCPU: &contracts.KaggleCPUSession{Profile: profile, OwnerID: identity.OwnerID, IssuedAt: now}}
	digest, _ := contracts.Digest(bundle)
	envelope := contracts.FiniteBundleEnvelope{BundleDigest: digest, Bundle: bundle}
	if err := envelope.Validate(); err != nil {
		t.Fatal(err)
	}
	profileDigest, _ := contracts.Digest(profile)
	plan := StagePlan{Key: identity.OwnerID + "-input", Bundle: envelope, WorkersPerSession: 1}
	spec := TrustedBootstrapSpec{Input: ProvisionedCPUInput{Ref: Ref{Owner: "authorized", Slug: "supplied-private", Version: 7, Private: true}, BundleDigest: digest, ProfileDigest: profileDigest, Inventory: append([]contracts.Artifact(nil), bundle.Blobs...)}, SubmissionKey: identity.OwnerID + "-execution", InputRoot: "/mounted/input", AgentPath: "/mounted/input/bin/hermes-agent", AgentArtifact: artifact("prequalified infrastructure agent bytes"), AgentVersion: "dev", Runtimes: []agent.FiniteRuntimeBinding{{Reference: ref, Argv: []string{"/mounted/input/bin/application"}, SupportPaths: map[string]string{support.Digest: "/mounted/input/support/data"}}}, PrivateRoot: "/private/sdk", SavedWorkingRoot: "/saved/working", PublicationRoot: "/saved/working/compact", MetadataDirectory: "/deployment/metadata", DeploymentBudgetBytes: 1 << 20, MaxArtifactBytes: 32 << 20}
	return plan, spec
}
func nbConfiguration(t *testing.T, source PreparedSource) notebookConfiguration {
	t.Helper()
	marker := "CONFIG = json.loads(zlib.decompress(base64.b64decode(\""
	_, tail, ok := strings.Cut(source.Text, marker)
	if !ok {
		t.Fatal("missing fixed bootstrap configuration")
	}
	encoded, _, ok := strings.Cut(tail, "\")))")
	if !ok {
		t.Fatal("unbounded bootstrap configuration")
	}
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := zlib.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	decoded, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if readErr != nil || closeErr != nil {
		t.Fatal("invalid compressed bootstrap configuration", readErr, closeErr)
	}
	var cfg notebookConfiguration
	if err = json.Unmarshal(decoded, &cfg); err != nil {
		t.Fatal(err)
	}
	return cfg
}
func TestNotebookPureDeterministicBindingAndSingleFiniteInvocation(t *testing.T) {
	plan, spec := nbFixture(t)
	first, err := GenerateNotebook(plan, spec)
	if err != nil {
		t.Fatal(err)
	}
	second, err := GenerateNotebook(plan, spec)
	if err != nil || first != second {
		t.Fatal("render depends on clock/filesystem/provider state", err)
	}
	binding, err := CPUInputBinding(plan, spec.Input, spec.SubmissionKey)
	if err != nil {
		t.Fatal(err)
	}
	binding.PublicationPrefix, err = CPUOutputPrefix(spec.SavedWorkingRoot, spec.PublicationRoot)
	if first.Binding.PublicationPrefix != "compact" {
		t.Fatal("prefix was not derived from saved/publication roots")
	}
	if err != nil || first.Binding != binding || first.SHA256 != contracts.Hash([]byte(first.Text)) || len(first.Text) > MaxPreparedSourceBytes {
		t.Fatalf("shared source stamp/hash/bound: %+v %v", first.Binding, err)
	}
	cfg := nbConfiguration(t, first)
	if cfg.Input != spec.Input.Ref || cfg.AgentPath != path.Join(spec.MetadataDirectory, "exec-"+spec.AgentArtifact.Digest) || cfg.PrivateRoot != spec.PrivateRoot || cfg.PublicationRoot != spec.PublicationRoot || cfg.Worker != plan.Bundle.Bundle.WorkerID || cfg.Session != plan.Bundle.Bundle.SessionID || cfg.Host != plan.Bundle.Bundle.HostID || cfg.WorkersPerSession != plan.WorkersPerSession {
		t.Fatal("bootstrap rebound approved paths or issued identities")
	}
	if len(cfg.Metadata) != 4 {
		t.Fatal("not exactly four deployment metadata files")
	}
	for _, file := range cfg.Metadata {
		body, err := base64.StdEncoding.DecodeString(file.Body)
		if err != nil {
			t.Fatal(err)
		}
		switch file.Name {
		case "sealed-bundle.json":
			var envelope contracts.FiniteBundleEnvelope
			if err = contracts.Decode(bytes.NewReader(body), &envelope); err != nil || envelope.BundleDigest != plan.Bundle.BundleDigest {
				t.Fatal("original envelope changed", err)
			}
			a, want := envelope.Bundle.Members[0].Work.Assignment, plan.Bundle.Bundle.Members[0].Work.Assignment
			if !a.StopNewUnitsAt.Equal(want.StopNewUnitsAt) || !a.TerminateAt.Equal(want.TerminateAt) || !a.HandoffDeadline.Equal(want.HandoffDeadline) {
				t.Fatal("original finite bounds rebased")
			}
		case "approved-profile.json":
			if contracts.Hash(body) != binding.ProfileDigest {
				t.Fatal("profile identity changed")
			}
		case "input-manifest.json":
			if contracts.Hash(body) != binding.InputManifestDigest {
				t.Fatal("authorized input manifest identity changed")
			}
		case "approved-runtimes.json":
			var refs []agent.FiniteRuntimeBinding
			if err = json.Unmarshal(body, &refs); err != nil || len(refs) != 1 || refs[0].Argv[0] != path.Join(spec.MetadataDirectory, "exec-"+spec.Runtimes[0].Reference.Executable.Digest) {
				t.Fatal("runtime approval changed", err)
			}
		default:
			t.Fatal("unexpected deployment file", file.Name)
		}
	}
	if strings.Count(first.Text, `"finite-run"`) != 1 {
		t.Fatal("not exactly one existing finite-run command")
	}
	for _, required := range []string{`"--bundle-metadata"`, `"--publication-root"`, `"--approved-kaggle-cpu-profile"`, `os.environ.clear()`, `env=ENV`, `os.O_NONBLOCK | os.O_NOFOLLOW`, `deployed executable mode mismatch`, `agent build metadata mismatch`, `hashlib.sha256`} {
		if !strings.Contains(first.Text, required) {
			t.Fatal("missing fixed bootstrap guard", required)
		}
	}
	for _, forbidden := range []string{`shell=True`, `os.system(`, `shutil`, `.chmod(`, `os.environ.copy()`, `os.getenv(`, `KAGGLE_KEY`, `KAGGLE_USERNAME`, `"--url"`, `"--cert"`, `"register"`, `"poll"`, `requests.`, `urllib.`, `pip install`, `rglob(`} {
		if strings.Contains(first.Text, forbidden) {
			t.Fatal("bootstrap added credentials/network/copy/runner behavior", forbidden)
		}
	}
}
func TestNotebookPublicationPrefixDerivesOnlyFromValidatedRoots(t *testing.T) {
	for _, tc := range []struct{ saved, publication, want string }{
		{"/saved/working", "/saved/working/nested/compact", "nested/compact"},
		{"/alternate/saved", "/alternate/saved/blobs", "blobs"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			plan, spec := nbFixture(t)
			spec.SavedWorkingRoot = tc.saved
			spec.PublicationRoot = tc.publication
			// Provider owner/slug text is not an independently selected output prefix.
			spec.Input.Ref.Slug = "unrelated-remote-output-name"
			source, err := GenerateNotebook(plan, spec)
			if err != nil {
				t.Fatal(err)
			}
			if source.Binding.PublicationPrefix != tc.want {
				t.Fatalf("derived prefix=%q want=%q", source.Binding.PublicationPrefix, tc.want)
			}
			cfg := nbConfiguration(t, source)
			if cfg.PublicationRoot != tc.publication || cfg.SavedWorkingRoot != tc.saved {
				t.Fatal("rendered paths differ from stamped prefix authority")
			}
			prefix, _, ok := strings.Cut(source.Text, "\n")
			if !ok {
				t.Fatal("missing immutable source stamp")
			}
			encoded := strings.TrimPrefix(prefix, "# hermes-cpu-source ")
			body, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				t.Fatal(err)
			}
			var stamped CPUSourceBinding
			if err = json.Unmarshal(body, &stamped); err != nil || stamped.PublicationPrefix != tc.want {
				t.Fatalf("prefix absent from immutable stamp: %+v %v", stamped, err)
			}
		})
	}
}

func TestNotebookRejectsUnqualifiedBindingsAndLayouts(t *testing.T) {
	cases := []struct {
		name   string
		change func(*StagePlan, *TrustedBootstrapSpec)
	}{
		{"public-input", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.Input.Ref.Private = false }},
		{"latest-input", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.Input.Ref.Version = 0 }},
		{"wrong-input-bundle", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.Input.BundleDigest = contracts.Hash([]byte("other")) }},
		{"wrong-profile", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.Input.ProfileDigest = contracts.Hash([]byte("other")) }},
		{"missing-inventory", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.Input.Inventory = s.Input.Inventory[:1] }},
		{"missing-submission-key", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.SubmissionKey = "" }},
		{"saved-private-root", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.PrivateRoot = "/saved/working/private" }},
		{"whole-saved-root", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.PublicationRoot = s.SavedWorkingRoot }},
		{"outside-publication", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.PublicationRoot = "/unowned/output" }},
		{"shared-input-private", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.PrivateRoot = s.InputRoot }},
		{"metadata-private", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.MetadataDirectory = "/private/sdk/config" }},
		{"metadata-saved", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.MetadataDirectory = "/saved/working/config" }},
		{"noncanonical-path", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.InputRoot = "/mounted/../input" }},
		{"path-control", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.AgentPath = "/mounted/input/bad\npath" }},
		{"outside-agent", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.AgentPath = "/unapproved/agent" }},
		{"outside-runtime", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.Runtimes[0].Argv[0] = "/unapproved/app" }},
		{"outside-support", func(_ *StagePlan, s *TrustedBootstrapSpec) {
			for key := range s.Runtimes[0].SupportPaths {
				s.Runtimes[0].SupportPaths[key] = "/unapproved/support"
			}
		}},
		{"missing-support", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.Runtimes[0].SupportPaths = nil }},
		{"extra-support", func(_ *StagePlan, s *TrustedBootstrapSpec) {
			s.Runtimes[0].SupportPaths[contracts.Hash([]byte("extra"))] = "/mounted/input/extra"
		}},
		{"changed-runtime-reference", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.Runtimes[0].Reference.Executable.Size++ }},
		{"argv-nul", func(_ *StagePlan, s *TrustedBootstrapSpec) {
			s.Runtimes[0].Argv = append(s.Runtimes[0].Argv, "bad\x00argument")
		}},
		{"zero-artifact-limit", func(_ *StagePlan, s *TrustedBootstrapSpec) { s.MaxArtifactBytes = 0 }},
		{"workers-exceed-budget", func(p *StagePlan, _ *TrustedBootstrapSpec) { p.WorkersPerSession = 3 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan, spec := nbFixture(t)
			tc.change(&plan, &spec)
			if source, err := GenerateNotebook(plan, spec); err == nil || source.Text != "" {
				t.Fatal("unsupported deployment rendered executable source", err)
			}
		})
	}
}
func TestNotebookExactDeploymentPortionAndWholeSourceBound(t *testing.T) {
	plan, spec := nbFixture(t)
	source, err := GenerateNotebook(plan, spec)
	if err != nil {
		t.Fatal(err)
	}
	cfg := nbConfiguration(t, source)
	var physical int64
	for _, file := range cfg.Metadata {
		b, err := base64.StdEncoding.DecodeString(file.Body)
		if err != nil {
			t.Fatal(err)
		}
		physical += int64(len(b))
	}
	for _, executable := range cfg.Executables {
		physical += executable.Artifact.Size
	}
	spec.DeploymentBudgetBytes = physical
	if _, err = GenerateNotebook(plan, spec); err != nil {
		t.Fatal("exact serialized file byte budget rejected", err)
	}
	spec.DeploymentBudgetBytes--
	if _, err = GenerateNotebook(plan, spec); err == nil {
		t.Fatal("deployment silently exceeds baseline portion")
	}
	spec.DeploymentBudgetBytes = plan.Bundle.Bundle.Members[0].Work.Budget.Approval.Baseline.SpoolBytes + 1
	if _, err = GenerateNotebook(plan, spec); err == nil {
		t.Fatal("new capacity invented beyond sealed baseline")
	}
	spec.DeploymentBudgetBytes = 1 << 20
	// Repeated text now compresses legitimately. Use deterministic high-entropy
	// printable text so only the final stamped source, not deployment, is too big.
	random := rand.New(rand.NewSource(1))
	argument := make([]byte, 980<<10)
	const alphabet = "!#$%'()*+,-./0123456789:;=?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[]^_`abcdefghijklmnopqrstuvwxyz{|}~"
	for i := range argument {
		argument[i] = alphabet[random.Intn(len(alphabet))]
	}
	spec.Runtimes[0].Argv = append(spec.Runtimes[0].Argv, string(argument))
	if source, err = GenerateNotebook(plan, spec); err == nil || err.Error() != "prepared source exceeds bound" || source.Text != "" {
		t.Fatal("whole encoded source/stamp bound ignored or masked by another limit", err)
	}
}
func TestNotebookApprovedArgumentsCannotInjectSource(t *testing.T) {
	plan, spec := nbFixture(t)
	literal := `")); __import__('os').system('DO_NOT_EXECUTE') #`
	spec.Runtimes[0].Argv = append(spec.Runtimes[0].Argv, literal)
	source, err := GenerateNotebook(plan, spec)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(source.Text, literal) || strings.Contains(source.Text, "DO_NOT_EXECUTE") {
		t.Fatal("approved argument escaped into Python source")
	}
	cfg := nbConfiguration(t, source)
	for _, file := range cfg.Metadata {
		if file.Name == "approved-runtimes.json" {
			body, _ := base64.StdEncoding.DecodeString(file.Body)
			var bindings []agent.FiniteRuntimeBinding
			if err = json.Unmarshal(body, &bindings); err != nil || bindings[0].Argv[1] != literal {
				t.Fatal("literal approved argument did not round-trip", err)
			}
		}
	}
}
