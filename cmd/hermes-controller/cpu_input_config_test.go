package main

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
)

// Only local configuration/setup tests live here. Actual automatic HTTP/service
// progression and normal-main lifecycle belong to cpu_input_service_test.go.
func cicAuto(t *testing.T, f *cmsFixture) cpuServiceConfig {
	t.Helper()
	cfg := f.cfg
	cfg.Input = nil
	cfg.InputStaging = &cpuServiceInputStaging{
		Dataset:       kaggle.CPUInputDatasetSpec{Owner: "automatic-dataset-owner", Slug: "automatic-private-input", Title: "Private synthetic input", LicenseName: "other"},
		UploadOrigins: []string{f.provider.URL},
	}
	// Explicit fixture paths follow the fixed input layout; the loader must not
	// invent dataset mounts or derive executable paths from a guessed Ref.
	bootstrap := *cfg.Bootstrap
	bootstrap.AgentPath = bootstrap.InputRoot + "/hermes-agent"
	bootstrap.Runtimes = append([]agent.FiniteRuntimeBinding(nil), bootstrap.Runtimes...)
	for i := range bootstrap.Runtimes {
		binding := &bootstrap.Runtimes[i]
		binding.Argv = append([]string(nil), binding.Argv...)
		binding.Argv[0] = bootstrap.InputRoot + "/blobs/" + binding.Reference.Executable.Digest
	}
	cfg.Bootstrap = &bootstrap
	return cfg
}

func cicPublishAgent(t *testing.T, f *cmsFixture) {
	t.Helper()
	body := []byte("separately supplied inert agent metadata; never executed")
	a := f.cfg.Bootstrap.AgentArtifact
	if a.Digest != contracts.Hash(body) || a.Size != int64(len(body)) {
		t.Fatal("fixture agent description changed")
	}
	if err := f.c.PublishArtifact(context.Background(), a.Digest, a.Size, "", bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
}

func cicLoad(t *testing.T, f *cmsFixture, cfg cpuServiceConfig) *cpuManagedService {
	t.Helper()
	cmsWrite(t, f.configFile, cfg)
	service, err := loadCPUManagedService(context.Background(), f.c, f.configFile)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(service.close)
	return service
}

func TestCPUInputConfigurationExactlyOneModeAndStaticFields(t *testing.T) {
	f := cmsNew(t)
	cicPublishAgent(t, f)
	automatic := cicAuto(t, f)
	for _, tc := range []struct {
		name   string
		change func(map[string]any)
	}{
		{"neither", func(v map[string]any) { v["input_staging"] = nil }},
		{"both", func(v map[string]any) { v["input"] = f.cfg.Input }},
		{"empty-auto", func(v map[string]any) { v["input_staging"] = map[string]any{} }},
		{"missing-dataset", func(v map[string]any) { delete(v["input_staging"].(map[string]any), "dataset") }},
		{"dataset-owner", func(v map[string]any) {
			delete(v["input_staging"].(map[string]any)["dataset"].(map[string]any), "owner")
		}},
		{"dataset-slug", func(v map[string]any) { v["input_staging"].(map[string]any)["dataset"].(map[string]any)["slug"] = "" }},
		{"dataset-title", func(v map[string]any) { v["input_staging"].(map[string]any)["dataset"].(map[string]any)["title"] = nil }},
		{"dataset-license", func(v map[string]any) {
			delete(v["input_staging"].(map[string]any)["dataset"].(map[string]any), "license_name")
		}},
		{"dataset-control", func(v map[string]any) {
			v["input_staging"].(map[string]any)["dataset"].(map[string]any)["slug"] = "bad\nslug"
		}},
		{"dataset-identity", func(v map[string]any) {
			v["input_staging"].(map[string]any)["dataset"].(map[string]any)["owner"] = "owner/other"
		}},
		{"dataset-private-toggle", func(v map[string]any) {
			v["input_staging"].(map[string]any)["dataset"].(map[string]any)["is_private"] = false
		}},
		{"dataset-version-toggle", func(v map[string]any) { v["input_staging"].(map[string]any)["dataset"].(map[string]any)["version"] = 1 }},
		{"no-origins", func(v map[string]any) { delete(v["input_staging"].(map[string]any), "upload_origins") }},
		{"empty-origins", func(v map[string]any) { v["input_staging"].(map[string]any)["upload_origins"] = []string{} }},
		{"http-origin", func(v map[string]any) {
			v["input_staging"].(map[string]any)["upload_origins"] = []string{"http://synthetic.invalid"}
		}},
		{"path-origin", func(v map[string]any) {
			v["input_staging"].(map[string]any)["upload_origins"] = []string{"https://synthetic.invalid/upload"}
		}},
		{"origin-userinfo", func(v map[string]any) {
			v["input_staging"].(map[string]any)["upload_origins"] = []string{"https://synthetic:fake@synthetic.invalid"}
		}},
		{"bootstrap-path", func(v map[string]any) { v["bootstrap"].(map[string]any)["private_root"] = "relative" }},
		{"bootstrap-agent", func(v map[string]any) { delete(v["bootstrap"].(map[string]any), "agent_artifact") }},
		{"bootstrap-budget", func(v map[string]any) { v["bootstrap"].(map[string]any)["deployment_budget_bytes"] = 0 }},
		{"bootstrap-baseline", func(v map[string]any) { v["bootstrap"].(map[string]any)["deployment_budget_bytes"] = int64(9 << 20) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var body map[string]any
			if err := json.Unmarshal(encodedKPC(t, automatic), &body); err != nil {
				t.Fatal(err)
			}
			tc.change(body)
			cmsWrite(t, f.configFile, body)
			service, err := loadCPUManagedService(context.Background(), f.c, f.configFile)
			if service != nil {
				service.close()
			}
			if err == nil || f.calls.Load() != 0 {
				t.Fatal("invalid static input configuration accepted or contacted HTTP", err)
			}
		})
	}
	for _, field := range []string{"agent", "manifest", "checkpoint", "save_checkpoint", "open_artifact", "authorization", "private", "ref"} {
		t.Run("unknown-auto-"+field, func(t *testing.T) {
			var body map[string]any
			if err := json.Unmarshal(encodedKPC(t, automatic), &body); err != nil {
				t.Fatal(err)
			}
			body["input_staging"].(map[string]any)[field] = "request-selected"
			cmsWrite(t, f.configFile, body)
			if service, err := loadCPUManagedService(context.Background(), f.c, f.configFile); err == nil {
				service.close()
				t.Fatal("dynamic/credential/private/source authority accepted in static JSON")
			}
		})
	}
}

func TestCPUInputAutoConfigurationNeverRendersDuringStaging(t *testing.T) {
	f := cmsNew(t)
	cicPublishAgent(t, f)
	cfg := cicAuto(t, f)
	// A positive but insufficient deployment allowance would fail rendering.
	// It must not force a fabricated input Ref/dry render before StageReady.
	cfg.Bootstrap.DeploymentBudgetBytes = 1
	service := cicLoad(t, f, cfg)
	current := f.owner
	current.Phase = controller.ManagedStaging
	for _, ref := range []*kaggle.Ref{nil, {Owner: cfg.InputStaging.Dataset.Owner, Slug: cfg.InputStaging.Dataset.Slug, Version: 1, Private: true}} {
		current.Input = ref
		result, err := service.setup(context.Background(), current, f.plan, nil)
		if err != nil || result.Source != (kaggle.PreparedSource{}) || result.QualifiedInput != nil || result.InputStaging == nil {
			t.Fatal("staging invented input/source or used a positive-unready input", err)
		}
		if result.InputStaging.Agent != cfg.Bootstrap.AgentArtifact || result.InputStaging.Dataset != cfg.InputStaging.Dataset || result.InputStaging.SaveCheckpoint != nil || result.InputStaging.OpenArtifact != nil || len(result.InputStaging.Manifest.Files) != 0 || len(result.InputStaging.Checkpoint.Uploads) != 0 {
			t.Fatal("loader fabricated dynamic staging bindings")
		}
		result.InputStaging.UploadOrigins[0] = "https://changed.invalid"
	}
	result, err := service.setup(context.Background(), current, f.plan, nil)
	if err != nil || result.InputStaging.UploadOrigins[0] != f.provider.URL || f.calls.Load() != 0 {
		t.Fatal("per-claim static snapshot was mutable or load/setup called provider", err)
	}
}

func TestCPUInputAutoConfigurationUsesCurrentReadyInputAndOpaquePin(t *testing.T) {
	f := cmsNew(t)
	cicPublishAgent(t, f)
	cfg := cicAuto(t, f)
	service := cicLoad(t, f, cfg)
	if f.owner.Input != nil {
		t.Fatal("fixture no longer models startup before readiness")
	}
	current := f.owner
	current.Phase = controller.ManagedStaged
	observed := kaggle.Ref{Owner: cfg.InputStaging.Dataset.Owner, Slug: cfg.InputStaging.Dataset.Slug, Version: 1, Private: true}
	current.Input = &observed
	result, err := service.setup(context.Background(), current, f.plan, nil)
	if err != nil || result.Source.Text == "" || result.Source.Binding.Input != observed || result.QualifiedInput != nil || result.InputStaging == nil {
		t.Fatal("ready claim did not render from current original input", err)
	}
	profile, _ := contracts.Digest(f.plan.Bundle.Bundle.KaggleCPU.Profile)
	input := kaggle.ProvisionedCPUInput{Ref: observed, BundleDigest: f.plan.Bundle.BundleDigest, ProfileDigest: profile, Inventory: f.plan.Bundle.Bundle.Blobs}
	expected, err := kaggle.CPUInputBinding(f.plan, input, current.SubmissionKey)
	if err != nil {
		t.Fatal(err)
	}
	expected.PublicationPrefix, err = kaggle.CPUOutputPrefix(cfg.Bootstrap.SavedWorkingRoot, cfg.Bootstrap.PublicationRoot)
	if err != nil {
		t.Fatal(err)
	}
	if result.Source.Binding != expected {
		t.Fatal("rendered source lost original plan/profile/inventory binding")
	}
	pinned := result.Source
	// The new configuration cannot re-render a pin even if its otherwise
	// structural deployment allowance could no longer generate that source.
	cfg.Bootstrap.DeploymentBudgetBytes = 1
	resumed := cicLoad(t, f, cfg)
	result, err = resumed.setup(context.Background(), current, f.plan, &pinned)
	if err != nil || result.Source != pinned || result.InputStaging == nil || result.QualifiedInput != nil {
		t.Fatal("pinned recovery regenerated source or changed library mode", err)
	}
	if pinned.Binding != expected || f.owner.Input != nil || cfg.Input != nil {
		t.Fatal("setup mutated original source/configuration/startup owner")
	}
	for _, change := range []func(*kaggle.Ref){func(r *kaggle.Ref) { r.Private = false }, func(r *kaggle.Ref) { r.Version = 2 }, func(r *kaggle.Ref) { r.Owner = "other" }, func(r *kaggle.Ref) { r.Slug = "other" }} {
		bad := observed
		change(&bad)
		current.Input = &bad
		if _, err := service.setup(context.Background(), current, f.plan, nil); err == nil {
			t.Fatal("unready/different input became rendering authority")
		}
	}
	current.Input = nil
	if _, err := service.setup(context.Background(), current, f.plan, nil); err == nil {
		t.Fatal("staged phase without positive input fabricated one")
	}
	current.Input = &observed
	badPin := pinned
	badPin.Binding.PublicationPrefix = "different"
	if _, err := service.setup(context.Background(), current, f.plan, &badPin); err == nil {
		t.Fatal("opaque pin with different original binding accepted")
	}
	if f.calls.Load() != 0 {
		t.Fatal("configuration/setup performed HTTP")
	}
}

func TestCPUInputConfigurationSuppliedModeRemainsDefault(t *testing.T) {
	f := cmsNew(t)
	service := cicLoad(t, f, f.cfg)
	result, err := service.setup(context.Background(), f.owner, f.plan, nil)
	if err != nil || result.InputStaging != nil || result.QualifiedInput == nil || result.Source.Text == "" || !reflect.DeepEqual(*result.QualifiedInput, f.cfg.Input.value()) {
		t.Fatal("nil automatic mode changed supplied configuration", err)
	}
	if result.Owner != f.cfg.HTTP.Owner || result.Owner == result.QualifiedInput.Ref.Owner || strings.Contains(result.Source.Text, cmsFakeAuthorization) || f.calls.Load() != 0 {
		t.Fatal("identity/auth/local-only supplied contract changed")
	}
}
