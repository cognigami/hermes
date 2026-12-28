package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
)

func TestStandingCPURecoveryOnlyPreservesOldTemplateDigestAndRenderedValues(t *testing.T) {
	cfg := standingTemplateFixture()
	legacy, err := contracts.Digest(cfg)
	if err != nil {
		t.Fatal(err)
	}
	oldRendered, err := renderStandingCPU(cfg, 7)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RecoveryOnly = true
	digest, err := cpuStandingConfigurationDigest(cfg)
	if err != nil || digest != legacy || !cfg.RecoveryOnly {
		t.Fatal("recovery-only changed/mutated the original standing template digest", err)
	}
	rendered, err := renderStandingCPU(cfg, 7)
	if err != nil {
		t.Fatal(err)
	}
	rendered.RecoveryOnly = false
	before, _ := json.Marshal(oldRendered)
	after, _ := json.Marshal(rendered)
	if !bytes.Equal(before, after) {
		t.Fatal("recovery-only altered old per-owner deployment values")
	}
	cfg.Bootstrap.MemoryDiagnosticsVersion = contracts.MemoryDiagnosticsVersion
	enabled, err := cpuStandingConfigurationDigest(cfg)
	if err != nil || enabled == legacy {
		t.Fatal("diagnostics capability was incorrectly excluded from template digest", err)
	}
}

func TestStandingCPURecoveryOnlyIssuerDoesNotTouchControllerOrNextOrdinal(t *testing.T) {
	// No controller or even valid interval is supplied: recovery-only must
	// wait for cancellation before ticker/state/next-ordinal/Issue access.
	entry := &cpuServiceEntry{prepared: &cpuPreparedService{cfg: cpuServiceConfig{RecoveryOnly: true, StandingPlan: &cpuStandingPlan{ServiceID: "original-service"}}}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- entry.issueStanding(ctx, nil) }()
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal("recovery-only issuer did not preserve ordinary cancellation")
	}
}

func TestStandingCPURecoveryOnlyLoaderSkipsFreshPlanPreflight(t *testing.T) {
	f := cmsNew(t)
	cfg := cicAuto(t, f)
	cfg.OwnerID = ""
	cfg.StandingPlan = &cpuStandingPlan{ServiceID: "recovery-only-old-service", MemberLimit: 1, StopAfterMillis: 120000, TerminateAfterMillis: 180000, HandoffAfterMillis: 300000}
	cfg.HTTP.Slug = "original-notebook-{sequence}"
	cfg.HTTP.CapacityRefusalCooldownMillis = 20
	cfg.InputStaging.Dataset.Slug = "original-input-{sequence}"
	cfg.InputStaging.Dataset.Title = "Original input {sequence}"
	cfg.Bootstrap.InputRoot = "/input/{dataset_slug}"
	cfg.Bootstrap.AgentPath = "/input/{dataset_slug}/hermes-agent"
	cfg.Bootstrap.PrivateRoot = "/private/session-{sequence}"
	cfg.Bootstrap.PublicationRoot = cfg.Bootstrap.SavedWorkingRoot + "/compact-{sequence}"
	cfg.Bootstrap.MetadataDirectory = "/metadata/session-{sequence}"
	for i := range cfg.Bootstrap.Runtimes {
		cfg.Bootstrap.Runtimes[i].Argv[0] = "/input/{dataset_slug}/blobs/" + cfg.Bootstrap.Runtimes[i].Reference.Executable.Digest
	}
	cfg.RecoveryOnly = true
	cmsWrite(t, f.configFile, cfg)
	// Both controller and fresh planning approval are deliberately absent.
	// Static protected-file preparation still runs, but no StandingState or
	// ValidateStandingKaggleCPUPlanSetup call can be reached.
	entries, err := loadCPUManagedServices(context.Background(), nil, []string{f.configFile}, nil)
	if err != nil || len(entries) != 1 {
		t.Fatal("recovery-only incorrectly required fresh issuance preflight", err)
	}
	for _, entry := range entries {
		entry.prepared.close()
	}
	if f.calls.Load() != 0 {
		t.Fatal("recovery-only preparation performed provider HTTP")
	}
}

func TestCPUConfigurationRejectsUnsupportedDiagnosticsAndNonstandingRecoveryOnly(t *testing.T) {
	f := cmsNew(t)
	for _, mode := range []int{-1, 2, 100} {
		cfg := f.cfg
		bootstrap := *cfg.Bootstrap
		bootstrap.MemoryDiagnosticsVersion = mode
		cfg.Bootstrap = &bootstrap
		cmsWrite(t, f.configFile, cfg)
		if prepared, err := prepareCPUManagedService(f.configFile); err == nil {
			prepared.close()
			t.Fatal("unsupported configured diagnostics version accepted")
		}
	}
	cfg := f.cfg
	cfg.RecoveryOnly = true
	cmsWrite(t, f.configFile, cfg)
	if prepared, err := prepareCPUManagedService(f.configFile); err == nil {
		prepared.close()
		t.Fatal("recovery-only accepted a fixed-owner entry")
	}
	cfg.OwnerID = ""
	request := contracts.KaggleCPUPlanRequest{SchemaVersion: 1}
	cfg.PlanRequest = &request
	cmsWrite(t, f.configFile, cfg)
	if prepared, err := prepareCPUManagedService(f.configFile); err == nil {
		prepared.close()
		t.Fatal("recovery-only accepted a finite planning entry")
	}
	if f.calls.Load() != 0 {
		t.Fatal("invalid local configuration performed HTTP")
	}
}

func TestCPUFutureDiagnosticsNeverRerendersAnOldPinnedSource(t *testing.T) {
	f := cmsNew(t)
	cicPublishAgent(t, f)
	cfg := cicAuto(t, f)
	service := cicLoad(t, f, cfg)
	current := f.owner
	current.Phase = controller.ManagedStaged
	input := kaggle.Ref{Owner: cfg.InputStaging.Dataset.Owner, Slug: cfg.InputStaging.Dataset.Slug, Version: 1, Private: true}
	current.Input = &input
	original, err := service.setup(context.Background(), current, f.plan, nil)
	if err != nil || original.Source.Binding.MemoryDiagnosticsVersion != 0 {
		t.Fatal("legacy source fixture failed", err)
	}
	pin := original.Source
	budget := cfg.Bootstrap.DeploymentBudgetBytes
	cfg.Bootstrap.DeploymentBudgetBytes = 1
	recovery := cicLoad(t, f, cfg)
	resumed, err := recovery.setup(context.Background(), current, f.plan, &pin)
	if err != nil || resumed.Source != pin {
		t.Fatal("legacy recovery regenerated pinned source", err)
	}
	cfg.Bootstrap.DeploymentBudgetBytes = budget
	cfg.Bootstrap.MemoryDiagnosticsVersion = contracts.MemoryDiagnosticsVersion
	future := cicLoad(t, f, cfg)
	if _, err := future.setup(context.Background(), current, f.plan, &pin); err == nil {
		t.Fatal("future configured mode changed an existing mode-zero pin")
	}
	fresh, err := future.setup(context.Background(), current, f.plan, nil)
	if err != nil || fresh.Source.Binding.MemoryDiagnosticsVersion != contracts.MemoryDiagnosticsVersion || fresh.Source == pin {
		t.Fatal("fresh explicitly approved source did not bind v1", err)
	}
	if f.calls.Load() != 0 {
		t.Fatal("source recovery/rendering performed provider HTTP")
	}
}

func TestCPUBootstrapSpecCarriesExplicitDiagnosticsVersion(t *testing.T) {
	f := cmsNew(t)
	cfg := f.cfg
	bootstrap := *cfg.Bootstrap
	bootstrap.MemoryDiagnosticsVersion = contracts.MemoryDiagnosticsVersion
	cfg.Bootstrap = &bootstrap
	spec := cpuBootstrapSpec(cfg, "original-submission-key")
	if spec.MemoryDiagnosticsVersion != contracts.MemoryDiagnosticsVersion || spec.AgentArtifact != cfg.Bootstrap.AgentArtifact || spec.AgentVersion != cfg.Bootstrap.AgentVersion {
		t.Fatal("diagnostics mode did not preserve explicit approved agent binding")
	}
}
