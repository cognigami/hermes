package controller

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"hermes/internal/agent"
	"hermes/internal/contracts"
)

// Explicit NumPy environment from the supported local check only. No ambient
// Python discovery, interpreter copying, finite runtime approval or Kaggle use.
func ScenarioPythonStudyConnected(t *testing.T, constructors HTTPConstructors) {
	python := os.Getenv("HERMES_TEST_PYTHON_STUDY_INTERPRETER")
	if python == "" {
		t.Skip("explicit Python-study interpreter not supplied")
	}
	if !filepath.IsAbs(python) {
		t.Fatal("Python-study interpreter must be absolute")
	}
	// Keep this spelling: resolving its symlink would discard venv context.
	directory, err := filepath.Abs("../../examples/python-study")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	cfg := Config{
		Root: filepath.Join(root, "controller"), Workers: []string{"worker"},
		ResourcePolicy: fixtureResourcePolicy([]string{"worker"}),
		Runtime:        "python-study-v1", Validator: "python-study-v1", Profile: "synthetic-local",
		ValidatorArgv:    []string{python, "-B", filepath.Join(directory, "agent_validator.py")},
		MaxArtifactBytes: 1 << 20, MaxConcurrent: 1,
		StopAfter: 10 * time.Second, TerminateAfter: 12 * time.Second, HandoffAfter: 14 * time.Second,
	}
	c, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	wire := workflowWire(t, constructors, c, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	input, err := os.ReadFile(filepath.Join(directory, "input.csv"))
	if err != nil {
		t.Fatal(err)
	}
	artifact := contracts.Artifact{Digest: contracts.Hash(input), Size: int64(len(input)), MediaType: "text/csv"}
	if err = wire.operator.Publish(ctx, artifact.Digest, artifact.Size, "", bytes.NewReader(input)); err != nil {
		t.Fatal(err)
	}
	unit := contracts.Unit{
		SchemaVersion: 1, UnitID: "python-regression", SpecDigest: contracts.Hash([]byte("python-study-v1:" + artifact.Digest)),
		Inputs: []contracts.Artifact{artifact}, Operation: "least-squares-v1", Runtime: cfg.Runtime, Validator: cfg.Validator,
	}
	submission := contracts.Submission{
		SchemaVersion: 1, RequestID: "python-study-submit", RunID: "python-study-run", Units: []contracts.Unit{unit},
		Packages: []contracts.Package{{SchemaVersion: 1, PackageID: "python-study-package", Units: []contracts.UnitRef{{UnitID: unit.UnitID, SpecDigest: unit.SpecDigest}}}},
	}
	if err = wire.operator.Do(ctx, "POST", "/v1/runs", submission, nil); err != nil {
		t.Fatal(err)
	}
	validated, worked := make(chan error, 1), make(chan error, 1)
	// Cleanup runs before the fixture server and controller close, on success
	// AND failure. Joined unexpected/cancellation errors must remain visible.
	t.Cleanup(func() {
		cancel()
		for name, done := range map[string]<-chan error{"agent": worked, "validator": validated} {
			if err := <-done; err != nil && err != context.Canceled {
				t.Errorf("%s exit: %v", name, err)
			}
		}
	})
	go func() { validated <- c.RunValidators(ctx) }()
	go func() {
		worked <- agent.Run(ctx, agent.Config{
			Root: filepath.Join(root, "agent"), WorkerID: "worker", HostID: "worker", SessionID: "python-study-session",
			Runtime: cfg.Runtime, Profile: cfg.Profile, Client: wire.worker,
			RuntimeArgv:      []string{python, "-B", filepath.Join(directory, "agent_adapter.py")},
			MaxArtifactBytes: 1 << 20, MaxConcurrent: 1, ShutdownGrace: 100 * time.Millisecond,
		})
	}()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		status, err := c.Status(ctx, submission.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if status.ValidationFailures != 0 || status.Conflicts != 0 || status.UncertainAssignments != 0 {
			t.Fatalf("unexpected Python-study state: %+v", status)
		}
		if status.Accepted == 1 && status.Quiescent {
			if status.Units != 1 {
				t.Fatalf("not exactly one accepted Python unit: %+v", status)
			}
			t.Log("ordinary NumPy study accepted by independent stdlib validator over native agent/mTLS path")
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Python study did not complete: %+v", status)
		case <-ticker.C:
		}
	}
}
