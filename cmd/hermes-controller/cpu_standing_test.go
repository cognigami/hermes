package main

import (
	"reflect"
	"strings"
	"testing"

	"hermes/internal/agent"
	"hermes/internal/controller/kaggle"
)

func standingTemplateFixture() cpuServiceConfig {
	return cpuServiceConfig{
		StandingPlan: &cpuStandingPlan{ServiceID: "approved-service"},
		HTTP:         &cpuServiceHTTP{Owner: "owner", Slug: "isolated-run-{sequence}", Origin: "https://api.kaggle.com", CAFile: "/private/ca.pem", AuthorizationFile: "/private/auth.json"},
		InputStaging: &cpuServiceInputStaging{Dataset: kaggle.CPUInputDatasetSpec{Owner: "owner", Slug: "isolated-input-{sequence}", Title: "Approved input {sequence}", LicenseName: "other"}},
		Bootstrap: &cpuServiceBootstrap{
			InputRoot:    "/kaggle/input/datasets/owner/{dataset_slug}",
			AgentPath:    "/kaggle/input/datasets/owner/{dataset_slug}/hermes-agent",
			AgentVersion: "dev", PrivateRoot: "/kaggle/private-{sequence}",
			PublicationRoot:   "/kaggle/working/compact-{sequence}",
			MetadataDirectory: "/kaggle/deploy-{sequence}", SavedWorkingRoot: "/kaggle/working",
			Runtimes: []agent.FiniteRuntimeBinding{{Argv: []string{"/kaggle/input/datasets/owner/{dataset_slug}/blobs/executable", "literal"}, SupportPaths: map[string]string{"support": "/kaggle/input/datasets/owner/{dataset_slug}/blobs/support"}}},
		},
	}
}

func TestStandingCPUTemplateExpansionIsExplicitAndDoesNotMutate(t *testing.T) {
	cfg := standingTemplateFixture()
	before, err := cpuStandingConfigurationDigest(cfg)
	if err != nil {
		t.Fatal(err)
	}
	one, err := renderStandingCPU(cfg, 1)
	if err != nil {
		t.Fatal(err)
	}
	two, err := renderStandingCPU(cfg, 2)
	if err != nil {
		t.Fatal(err)
	}
	if one.HTTP.Slug != "isolated-run-1" || two.HTTP.Slug != "isolated-run-2" || one.InputStaging.Dataset.Slug != "isolated-input-1" || two.InputStaging.Dataset.Slug != "isolated-input-2" || one.Bootstrap.InputRoot != "/kaggle/input/datasets/owner/isolated-input-1" || !strings.Contains(two.Bootstrap.Runtimes[0].Argv[0], "/isolated-input-2/") || two.Bootstrap.SavedWorkingRoot != "/kaggle/working" {
		t.Fatal("standing identities/paths were guessed or not expanded")
	}
	one.Bootstrap.Runtimes[0].Argv[0] = "changed"
	one.Bootstrap.Runtimes[0].SupportPaths["support"] = "changed"
	after, err := cpuStandingConfigurationDigest(cfg)
	if err != nil || before != after || reflect.DeepEqual(one.Bootstrap.Runtimes[0].Argv, two.Bootstrap.Runtimes[0].Argv) {
		t.Fatal("per-owner expansion mutated the frozen standing template")
	}
}

func TestStandingCPUTemplatesDoNotExpandCredentialsOriginsOrScientificArguments(t *testing.T) {
	for _, mutate := range []func(*cpuServiceConfig){
		func(c *cpuServiceConfig) { c.HTTP.Slug = "constant" },
		func(c *cpuServiceConfig) { c.InputStaging.Dataset.Slug = "constant" },
		func(c *cpuServiceConfig) { c.HTTP.Slug += "{sequence}" },
		func(c *cpuServiceConfig) { c.HTTP.Owner = "owner-{sequence}" },
		func(c *cpuServiceConfig) { c.HTTP.AuthorizationFile = "/private/{sequence}.json" },
		func(c *cpuServiceConfig) { c.HTTP.Origin = "https://{sequence}.invalid" },
		func(c *cpuServiceConfig) { c.InputStaging.UploadOrigins = []string{"https://{sequence}.invalid"} },
		func(c *cpuServiceConfig) { c.Bootstrap.InputRoot = "/kaggle/input/constant" },
		func(c *cpuServiceConfig) { c.Bootstrap.PrivateRoot = "/kaggle/{unknown}" },
		func(c *cpuServiceConfig) { c.Bootstrap.Runtimes[0].Argv[1] = "seed={sequence}" },
	} {
		cfg := standingTemplateFixture()
		mutate(&cfg)
		if _, err := renderStandingCPU(cfg, 1); err == nil {
			t.Fatal("standing expansion accepted a missing identity token or unapproved template field")
		}
	}
}
