package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCPUTemplateDigestExactPureAndRecoverySwitchIndependent(t *testing.T) {
	cfg := standingTemplateFixture()
	cfg.SchemaVersion = 1
	cfg.StandingPlan.MemberLimit = 1
	cfg.StandingPlan.StopAfterMillis, cfg.StandingPlan.TerminateAfterMillis, cfg.StandingPlan.HandoffAfterMillis = 1000, 2000, 3000
	// Fixture credential/runtime paths deliberately do not exist; preview must
	// not prepare clients, contact a provider, open credentials or any root.
	path := filepath.Join(t.TempDir(), "future.json")
	for _, recovery := range []bool{false, true} {
		cfg.RecoveryOnly = recovery
		body, _ := json.Marshal(cfg)
		if err := os.WriteFile(path, body, 0600); err != nil {
			t.Fatal(err)
		}
		want, err := cpuStandingConfigurationDigest(cfg)
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		handled, err := runCPUTemplateDigestCommand([]string{"cpu-template-digest", path}, &out)
		if !handled || err != nil || out.String() != want+"\n" || len(strings.TrimSpace(out.String())) != 64 {
			t.Fatal("pure exact digest preview of supplied synthetic config", err, errors.Unwrap(err))
		}
	}
}

func TestCPUTemplateDigestInvalidInputHasNoOutputOrPrivateEcho(t *testing.T) {
	path := filepath.Join(t.TempDir(), "invalid.json")
	for _, body := range []string{`{}`, `{"schema_version":1,"standing":null}`, `{"PRIVATE-CAPABILITY":"https://synthetic.invalid/SECRET"}`, "{"} {
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if handled, err := runCPUTemplateDigestCommand([]string{"cpu-template-digest", path}, &out); !handled || err == nil || out.Len() != 0 || strings.Contains(err.Error(), "PRIVATE-CAPABILITY") || strings.Contains(err.Error(), "SECRET") {
			t.Fatal("digest preview exposed invalid/private config", handled, err)
		}
	}
	for _, args := range [][]string{{"cpu-template-digest"}, {"cpu-template-digest", "one", "two"}, {"cpu-template-digest", "relative"}} {
		if handled, err := runCPUTemplateDigestCommand(args, new(bytes.Buffer)); !handled || err == nil {
			t.Fatal("invalid digest arguments accepted", handled, err)
		}
	}
	if handled, err := runCPUTemplateDigestCommand([]string{"other"}, new(bytes.Buffer)); handled || err != nil {
		t.Fatal("digest command intercepted another operation")
	}
}
