package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller"

	"golang.org/x/sys/unix"
)

func kpcConfig(ref contracts.FiniteRuntimeRef) kaggleCPUPlanningConfig {
	ref.GOOS = "linux"
	return kaggleCPUPlanningConfig{profile: contracts.KaggleCPUProfile{SchemaVersion: 1, ID: "local-cpu-four", Revision: 1, Capacity: contracts.ResourceVector{CPUMilli: 4000, MemoryBytes: 512 << 20, SpoolBytes: 128 << 20}, MaxSessionSeconds: 3600, GOARCH: "amd64", ISABaseline: "v1"}, templateHost: "controller", runtimes: []contracts.FiniteRuntimeRef{ref}, managed: controller.ManagedConfig{MaxSessions: 2, WorkersPerSession: 1}}
}
func kpcBytes(t *testing.T, cfg kaggleCPUPlanningConfig, change func(map[string]any)) []byte {
	t.Helper()
	value := map[string]any{"schema_version": 1, "profile": cfg.profile, "policy_host_template_id": cfg.templateHost, "approved_runtimes": cfg.runtimes, "managed": map[string]any{"max_sessions": cfg.managed.MaxSessions, "workers_per_session": cfg.managed.WorkersPerSession}}
	if cfg.managed.MaxUnitsPerAssignment > 0 {
		value["max_units_per_assignment"] = cfg.managed.MaxUnitsPerAssignment
	}
	if change != nil {
		change(value)
	}
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func TestKaggleCPUPlanningConfigProspectiveUnitCap(t *testing.T) {
	cfg := kpcConfig(contracts.FiniteRuntimeRef{})
	for _, value := range []any{nil, 1, 64, 0, -1, 65, 1.5, "1"} {
		body := kpcBytes(t, cfg, func(v map[string]any) { v["max_units_per_assignment"] = value })
		parsed, err := loadKaggleCPUPlanningConfig(bytes.NewReader(body))
		want := value == 1 || value == 64
		if (err == nil) != want {
			t.Fatalf("cap %v accepted=%v, want %v: %v", value, err == nil, want, err)
		}
		if want && parsed.managed.MaxUnitsPerAssignment != value.(int) {
			t.Fatal("explicit server unit cap lost")
		}
	}
	parsed, err := loadKaggleCPUPlanningConfig(bytes.NewReader(kpcBytes(t, cfg, nil)))
	if err != nil || parsed.managed.MaxUnitsPerAssignment != 0 {
		t.Fatal("absent cap changed historical default", err)
	}
}

func TestKaggleCPUPlanningConfigStrictEnvelopeAndManagedLimits(t *testing.T) {
	cfg := kpcConfig(contracts.FiniteRuntimeRef{})
	for _, tc := range []struct {
		name, key string
		value     any
	}{
		{"version", "schema_version", 2}, {"null-version", "schema_version", nil}, {"profile", "profile", nil}, {"template", "policy_host_template_id", ""}, {"runtime-array", "approved_runtimes", nil}, {"managed", "managed", nil},
		{"zero-sessions", "managed", map[string]any{"max_sessions": 0, "workers_per_session": 1}},
		{"large-sessions", "managed", map[string]any{"max_sessions": 65, "workers_per_session": 1}},
		{"zero-workers", "managed", map[string]any{"max_sessions": 1, "workers_per_session": 0}},
		{"large-workers", "managed", map[string]any{"max_sessions": 1, "workers_per_session": 65}},
		{"argv-injection", "argv", []string{"/unapproved/runtime"}},
		{"worker-injection", "worker_id", "request-selected-worker"},
		{"managed-extra", "managed", map[string]any{"max_sessions": 1, "workers_per_session": 1, "argv": []string{"/runtime"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := kpcBytes(t, cfg, func(v map[string]any) { v[tc.key] = tc.value })
			if _, err := loadKaggleCPUPlanningConfig(bytes.NewReader(b)); err == nil {
				t.Fatal("invalid envelope accepted")
			}
		})
	}
	for _, body := range []string{`{}`, `{"schema_version":1,"schema_version":1}`, `{"schema_version":1,"managed":{"max_sessions":1,"max_sessions":2}}`, string(kpcBytes(t, cfg, nil)) + ` {}`, `{`, strings.Repeat(" ", contracts.MaxMetadataBytes+1)} {
		if _, err := loadKaggleCPUPlanningConfig(strings.NewReader(body)); err == nil {
			t.Fatal("malformed/duplicate/oversized configuration accepted")
		}
	}
	tooMany := cfg
	tooMany.runtimes = make([]contracts.FiniteRuntimeRef, contracts.MaxFiniteMembers+1)
	if _, err := loadKaggleCPUPlanningConfig(bytes.NewReader(kpcBytes(t, tooMany, nil))); err == nil {
		t.Fatal("unbounded reference array accepted")
	}
}
func TestKaggleCPUConfigurationUsesExistingSemanticValidatorAndCatalog(t *testing.T) {
	c, _, ref := finiteRuntimeFixture(t)
	valid := kpcConfig(ref)
	for _, tc := range []struct {
		name   string
		change func(*kaggleCPUPlanningConfig)
	}{
		{"cpu-authority", func(v *kaggleCPUPlanningConfig) { v.profile.Capacity.CPUMilli = 3000 }},
		{"missing-budget", func(v *kaggleCPUPlanningConfig) { v.profile.Capacity.MemoryBytes = 0 }},
		{"template", func(v *kaggleCPUPlanningConfig) { v.templateHost = "not-approved" }},
		{"runtime-contract", func(v *kaggleCPUPlanningConfig) { v.runtimes[0].Runtime = "other" }},
		{"runtime-target", func(v *kaggleCPUPlanningConfig) { v.runtimes[0].GOOS = "darwin" }},
		{"runtime-isa", func(v *kaggleCPUPlanningConfig) { v.runtimes[0].ISABaseline = "v2" }},
		{"runtime-size", func(v *kaggleCPUPlanningConfig) { v.runtimes[0].Executable.Size++ }},
		{"unpublished", func(v *kaggleCPUPlanningConfig) {
			v.runtimes[0].Executable.Digest = contracts.Hash([]byte("not-published"))
		}},
		{"ambiguous-runtime", func(v *kaggleCPUPlanningConfig) { v.runtimes = append(v.runtimes, v.runtimes[0]) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			cfg.runtimes = append([]contracts.FiniteRuntimeRef(nil), valid.runtimes...)
			tc.change(&cfg)
			path := filepath.Join(t.TempDir(), "planning.json")
			if err := os.WriteFile(path, kpcBytes(t, cfg, nil), 0600); err != nil {
				t.Fatal(err)
			}
			approval, err := configureKaggleCPUPlanning(context.Background(), c, path)
			if err == nil || approval != nil {
				t.Fatal("semantic/catalog validation bypassed")
			}
		})
	}
	path := filepath.Join(t.TempDir(), "planning.json")
	if err := os.WriteFile(path, kpcBytes(t, valid, nil), 0600); err != nil {
		t.Fatal(err)
	}
	approval, err := configureKaggleCPUPlanning(context.Background(), c, path)
	if err != nil || approval == nil || *approval != valid.managed {
		t.Fatalf("valid upfront approval: %+v %v", approval, err)
	}
	// Configuration is a scalar snapshot, not a live reference to this file.
	changed := valid
	changed.managed.MaxSessions = 3
	if err = os.WriteFile(path, kpcBytes(t, changed, nil), 0600); err != nil {
		t.Fatal(err)
	}
	if *approval != valid.managed {
		t.Fatal("file mutation changed returned server approval")
	}
}
func TestKaggleCPUConfigNonregularInputAndAbsentRestart(t *testing.T) {
	c, cfg, ref := finiteRuntimeFixture(t)
	valid := kpcConfig(ref)
	for _, kind := range []string{"directory", "fifo"} {
		t.Run(kind, func(t *testing.T) {
			path := t.TempDir()
			if kind == "fifo" {
				path = filepath.Join(path, "pipe")
				if err := unix.Mkfifo(path, 0600); err != nil {
					t.Fatal(err)
				}
			}
			done := make(chan error, 1)
			go func() { _, err := configureKaggleCPUPlanning(context.Background(), c, path); done <- err }()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("nonregular input accepted")
				}
			case <-time.After(time.Second):
				t.Fatal("nonregular configuration blocked startup")
			}
		})
	}
	path := filepath.Join(t.TempDir(), "planning.json")
	if err := os.WriteFile(path, kpcBytes(t, valid, nil), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := configureKaggleCPUPlanning(context.Background(), c, path); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := controller.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	approval, err := configureKaggleCPUPlanning(context.Background(), reopened, "")
	if err != nil || approval != nil {
		t.Fatalf("no-file startup restored approval: %+v %v", approval, err)
	}
	now := time.Now().UTC()
	request := controller.KaggleCPUPlanRequest{SchemaVersion: 1, RequestID: "new-instance-plan", BundleID: "new-instance-bundle", MemberLimit: 1, StopNewUnitsAt: now.Add(time.Minute), TerminateAt: now.Add(2 * time.Minute), HandoffDeadline: now.Add(3 * time.Minute)}
	if _, err = reopened.CreateKaggleCPUSession(context.Background(), valid.managed, request); !errors.Is(err, controller.ErrFiniteUnavailable) {
		t.Fatalf("new instance planning was configured without a file: %v", err)
	}
	// Persisted old descriptors remain readable; absence never reapplies them.
	db, err := sql.Open("sqlite", "file:"+filepath.Join(cfg.Root, "metadata.sqlite")+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var profileBytes []byte
	if err = db.QueryRow(`SELECT profile FROM fixed_cpu_config WHERE id=1`).Scan(&profileBytes); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(profileBytes, encodedKPC(t, valid.profile)) {
		t.Fatal("no-file startup rewrote prior profile")
	}
}
func encodedKPC(t *testing.T, value any) []byte {
	t.Helper()
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func TestKaggleCPUFlagPreservesVersionAndInspectionFastPaths(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) ([]byte, error) {
		prefix := []string{"-test.run=^TestFiniteMainEntryHelper$", "--", "--finite-main-helper"}
		return exec.Command(binary, append(prefix, args...)...).CombinedOutput()
	}
	out, err := run("--version", "--kaggle-cpu-planning-config", "/missing/planning.json")
	var version struct {
		SchemaVersion int `json:"schema_version"`
	}
	if err != nil || json.Unmarshal(out, &version) != nil || version.SchemaVersion != 1 {
		t.Fatalf("version required planning/TLS config: %s %v", out, err)
	}
	root := filepath.Join(t.TempDir(), "missing")
	out, err = run("check-quiescence", "--root", root)
	if err == nil || !bytes.Contains(out, []byte(`"state":"uncertain"`)) {
		t.Fatalf("inspection fast path changed: %s %v", out, err)
	}
	if _, err = os.Stat(root); !os.IsNotExist(err) {
		t.Fatal("inspection created missing state", err)
	}
}
