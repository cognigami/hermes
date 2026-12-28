package kaggle

import (
	"bytes"
	"compress/zlib"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

func TestNotebookMemoryDiagnosticsModeIsExplicitAndLegacyBytesStayUnchanged(t *testing.T) {
	plan, spec := nbFixture(t)
	legacy, err := GenerateNotebook(plan, spec)
	if err != nil {
		t.Fatal(err)
	}
	cfg := nbConfiguration(t, legacy)
	raw, err := json.Marshal(cfg)
	if err != nil || bytes.Contains(raw, []byte("memory_diagnostics_version")) || strings.Contains(legacy.Text, "--memory-diagnostics-version") || !strings.HasSuffix(legacy.Text, notebookSuffix) {
		t.Fatal("mode zero changed legacy bootstrap configuration or suffix", err)
	}
	// The exact old stamp shape/order excludes the new optional field. Its
	// bytes and the legacy compressed body must still reproduce mode zero.
	binding := legacy.Binding
	oldStamp, err := json.Marshal(struct {
		SubmissionKey       string `json:"submission_key"`
		BundleDigest        string `json:"bundle_digest"`
		ProfileDigest       string `json:"profile_digest"`
		InputManifestDigest string `json:"input_manifest_digest"`
		Input               Ref    `json:"input"`
		PublicationPrefix   string `json:"publication_prefix"`
	}{binding.SubmissionKey, binding.BundleDigest, binding.ProfileDigest, binding.InputManifestDigest, binding.Input, binding.PublicationPrefix})
	if err != nil {
		t.Fatal(err)
	}
	var compact bytes.Buffer
	writer := zlib.NewWriter(&compact)
	if _, err := writer.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	oldSource := "# hermes-cpu-source " + base64.StdEncoding.EncodeToString(oldStamp) + "\n" + notebookPrefix + base64.StdEncoding.EncodeToString(compact.Bytes()) + notebookSuffix
	if legacy.Text != oldSource || legacy.SHA256 != contracts.Hash([]byte(oldSource)) {
		t.Fatal("mode zero changed legacy rendered source/stamp bytes")
	}
	before, _ := json.Marshal(plan)
	spec.MemoryDiagnosticsVersion = contracts.MemoryDiagnosticsVersion
	enabled, err := GenerateNotebook(plan, spec)
	if err != nil {
		t.Fatal(err)
	}
	cfg = nbConfiguration(t, enabled)
	if cfg.MemoryDiagnosticsVersion != contracts.MemoryDiagnosticsVersion || enabled.Binding.MemoryDiagnosticsVersion != contracts.MemoryDiagnosticsVersion || enabled == legacy || strings.Count(enabled.Text, `"--memory-diagnostics-version"`) != 1 || !strings.Contains(enabled.Text, `str(CONFIG["memory_diagnostics_version"])`) {
		t.Fatal("explicit v1 did not bind bootstrap configuration and finite-run flag")
	}
	after, _ := json.Marshal(plan)
	if !bytes.Equal(before, after) {
		t.Fatal("diagnostic mode changed scientific plan/bundle bytes")
	}
	parsed, err := ParseCPUPreparedSource(legacy.Text)
	if err != nil || parsed != legacy || parsed.Binding.MemoryDiagnosticsVersion != 0 {
		t.Fatal("future diagnostics changed legacy retained source parsing", err)
	}
	parsed, err = ParseCPUPreparedSource(enabled.Text)
	if err != nil || parsed != enabled {
		t.Fatal("v1 source stamp did not preserve its explicit capability", err)
	}
}

func TestNotebookMemoryDiagnosticsRejectsUnsupportedVersions(t *testing.T) {
	for _, mode := range []int{-1, 2, 100} {
		plan, spec := nbFixture(t)
		spec.MemoryDiagnosticsVersion = mode
		if _, err := GenerateNotebook(plan, spec); err == nil {
			t.Fatal("renderer accepted unsupported diagnostics version")
		}
		binding, err := CPUInputBinding(plan, spec.Input, spec.SubmissionKey)
		if err != nil {
			t.Fatal(err)
		}
		binding.PublicationPrefix = "compact"
		binding.MemoryDiagnosticsVersion = mode
		if _, err := BindCPUPreparedSource(binding, "inert fixture body"); err == nil {
			t.Fatal("binder accepted unsupported diagnostics version")
		}
		raw, err := json.Marshal(binding)
		if err != nil {
			t.Fatal(err)
		}
		text := "# hermes-cpu-source " + base64.StdEncoding.EncodeToString(raw) + "\ninert fixture body"
		if _, err := ParseCPUPreparedSource(text); err == nil {
			t.Fatal("parser accepted unsupported diagnostics version")
		}
	}
}
