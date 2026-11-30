package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"time"
	"unicode/utf8"

	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"

	"golang.org/x/sys/unix"
)

type cpuServiceHTTP struct {
	Origin            string   `json:"origin"`
	Owner             string   `json:"owner"`
	Slug              string   `json:"slug"`
	CAFile            string   `json:"ca_file"`
	AuthorizationFile string   `json:"authorization_file"`
	TimeoutMillis     int64    `json:"timeout_millis"`
	DownloadOrigins   []string `json:"download_origins"`
	MaxSourceBytes    int      `json:"max_source_bytes"`
	MaxOutputBytes    int64    `json:"max_output_bytes"`
	Internet          *bool    `json:"internet"`
}
type cpuServiceBootstrap struct {
	InputRoot             string                       `json:"input_root"`
	AgentPath             string                       `json:"agent_path"`
	AgentArtifact         contracts.Artifact           `json:"agent_artifact"`
	AgentVersion          string                       `json:"agent_version"`
	Runtimes              []agent.FiniteRuntimeBinding `json:"runtimes"`
	PrivateRoot           string                       `json:"private_root"`
	SavedWorkingRoot      string                       `json:"saved_working_root"`
	PublicationRoot       string                       `json:"publication_root"`
	MetadataDirectory     string                       `json:"metadata_directory"`
	DeploymentBudgetBytes int64                        `json:"deployment_budget_bytes"`
	MaxArtifactBytes      int64                        `json:"max_artifact_bytes"`
}
type cpuServiceInput struct {
	Ref           kaggle.Ref           `json:"ref"`
	BundleDigest  string               `json:"bundle_digest"`
	ProfileDigest string               `json:"profile_digest"`
	Inventory     []contracts.Artifact `json:"inventory"`
}
type cpuServiceInputStaging struct {
	Dataset       kaggle.CPUInputDatasetSpec `json:"dataset"`
	UploadOrigins []string                   `json:"upload_origins"`
}

// Local schema checks only. Full manifest/checkpoint/effect validation remains
// in the existing library staging path after its protected originals are loaded.
func (s cpuServiceInputStaging) validate() error {
	for _, value := range []string{s.Dataset.Owner, s.Dataset.Slug, s.Dataset.Title, s.Dataset.LicenseName} {
		if value == "" || len(value) > 256 || !utf8.ValidString(value) || strings.TrimSpace(value) != value {
			return errors.New("explicit automatic input dataset fields required")
		}
		for _, r := range value {
			if r < 32 || r == 127 {
				return errors.New("invalid automatic input dataset text")
			}
		}
	}
	if strings.ContainsAny(s.Dataset.Owner+s.Dataset.Slug, "/\\?#") || len(s.UploadOrigins) == 0 {
		return errors.New("explicit dataset identity and upload origins required")
	}
	for _, value := range s.UploadOrigins {
		u, err := url.Parse(value)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" || u.Path != "" && u.Path != "/" {
			return errors.New("explicit HTTPS upload origins required")
		}
	}
	return nil
}

func (s cpuServiceInputStaging) value(agent contracts.Artifact) *kaggle.CPUInputStagingConfig {
	return &kaggle.CPUInputStagingConfig{Agent: agent, Dataset: s.Dataset, UploadOrigins: append([]string(nil), s.UploadOrigins...)}
}

type cpuServiceConfig struct {
	SchemaVersion  int                     `json:"schema_version"`
	OwnerID        string                  `json:"owner_id"`
	IntervalMillis int64                   `json:"interval_millis"`
	HTTP           *cpuServiceHTTP         `json:"http"`
	Input          *cpuServiceInput        `json:"input"`
	InputStaging   *cpuServiceInputStaging `json:"input_staging"`
	Bootstrap      *cpuServiceBootstrap    `json:"bootstrap"`
}
type cpuManagedService struct {
	ownerID  string
	interval time.Duration
	setup    controller.ManagedCPUSetup
	close    func()
}

func cpuServiceDuration(milliseconds int64) (time.Duration, error) {
	if milliseconds <= 0 || milliseconds > math.MaxInt64/int64(time.Millisecond) {
		return 0, errors.New("CPU service interval/timeout must be positive and representable")
	}
	return time.Duration(milliseconds) * time.Millisecond, nil
}
func cpuServiceRead(path string, maximum int64, secret bool) ([]byte, error) {
	if !strings.HasPrefix(path, "/") {
		return nil, errors.New("absolute CPU service configuration path required")
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > maximum {
		return nil, errors.New("CPU service input must be bounded regular file")
	}
	if secret {
		var stat unix.Stat_t
		if err := unix.Fstat(int(f.Fd()), &stat); err != nil {
			return nil, errors.New("CPU authorization file ownership unavailable")
		}
		mode := info.Mode() & (os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky)
		if (stat.Uid != uint32(os.Geteuid()) && stat.Uid != 0) || (mode != 0400 && mode != 0600) {
			return nil, errors.New("CPU authorization file must be private and owned by the service user or root")
		}
	}
	b, err := io.ReadAll(io.LimitReader(f, maximum+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > maximum {
		return nil, errors.New("CPU service input exceeds bound")
	}
	return b, nil
}
func cpuServiceAuthorization(path string) (string, error) {
	b, err := cpuServiceRead(path, 16<<10, true)
	if err != nil {
		return "", errors.New("CPU authorization file unavailable or unprotected")
	}
	var secret struct {
		SchemaVersion int    `json:"schema_version"`
		Authorization string `json:"authorization"`
	}
	if err = contracts.Decode(bytes.NewReader(b), &secret); err != nil || secret.SchemaVersion != 1 || secret.Authorization == "" || strings.TrimSpace(secret.Authorization) != secret.Authorization {
		return "", errors.New("invalid CPU authorization file")
	}
	for _, r := range secret.Authorization {
		if r < 32 || r == 127 {
			return "", errors.New("invalid CPU authorization file")
		}
	}
	return secret.Authorization, nil
}
func (input *cpuServiceInput) value() kaggle.ProvisionedCPUInput {
	return kaggle.ProvisionedCPUInput{Ref: input.Ref, BundleDigest: input.BundleDigest, ProfileDigest: input.ProfileDigest, Inventory: append([]contracts.Artifact(nil), input.Inventory...)}
}
func cpuBootstrapSpec(cfg cpuServiceConfig, key string) kaggle.TrustedBootstrapSpec {
	b := cfg.Bootstrap
	return kaggle.TrustedBootstrapSpec{Input: cfg.Input.value(), SubmissionKey: key, InputRoot: b.InputRoot, AgentPath: b.AgentPath, AgentArtifact: b.AgentArtifact, AgentVersion: b.AgentVersion, Runtimes: b.Runtimes, PrivateRoot: b.PrivateRoot, SavedWorkingRoot: b.SavedWorkingRoot, PublicationRoot: b.PublicationRoot, MetadataDirectory: b.MetadataDirectory, DeploymentBudgetBytes: b.DeploymentBudgetBytes, MaxArtifactBytes: b.MaxArtifactBytes}
}
func loadCPUManagedService(ctx context.Context, c *controller.Controller, file string) (*cpuManagedService, error) {
	if file == "" {
		return nil, nil
	}
	body, err := cpuServiceRead(file, contracts.MaxMetadataBytes, false)
	if err != nil {
		return nil, err
	}
	var cfg cpuServiceConfig
	if err = contracts.Decode(bytes.NewReader(body), &cfg); err != nil {
		return nil, err
	}
	if cfg.SchemaVersion != 1 || cfg.OwnerID == "" || len(cfg.OwnerID) > 256 || cfg.HTTP == nil || cfg.HTTP.Internet == nil || (cfg.Input == nil) == (cfg.InputStaging == nil) || cfg.Bootstrap == nil {
		return nil, errors.New("invalid supplied-owner CPU service configuration")
	}
	if cfg.InputStaging != nil {
		if err = cfg.InputStaging.validate(); err != nil {
			return nil, err
		}
	}
	interval, err := cpuServiceDuration(cfg.IntervalMillis)
	if err != nil {
		return nil, err
	}
	timeout, err := cpuServiceDuration(cfg.HTTP.TimeoutMillis)
	if err != nil {
		return nil, err
	}
	owner, err := c.ManagedSession(ctx, cfg.OwnerID)
	if err != nil {
		return nil, err
	}
	envelope, err := c.FiniteBundle(ctx, owner.BundleID)
	if err != nil {
		return nil, err
	}
	if envelope.BundleDigest != owner.BundleDigest || envelope.Bundle.KaggleCPU == nil || envelope.Bundle.KaggleCPU.OwnerID != owner.ID {
		return nil, errors.New("CPU service requires its original sealed fixed-profile owner")
	}
	plan := kaggle.StagePlan{Key: owner.StageKey, Bundle: envelope, WorkersPerSession: owner.WorkersPerSession}
	if err = kaggle.ValidateCPUStagePlan(plan); err != nil {
		return nil, err
	}
	prefix, err := kaggle.CPUOutputPrefix(cfg.Bootstrap.SavedWorkingRoot, cfg.Bootstrap.PublicationRoot)
	if err != nil {
		return nil, err
	}
	var expected kaggle.CPUSourceBinding
	if cfg.Input != nil {
		expected, err = kaggle.CPUInputBinding(plan, cfg.Input.value(), owner.SubmissionKey)
		if err != nil {
			return nil, err
		}
		expected.PublicationPrefix = prefix
	}
	// Only structural deployment checks here; source/profile/authority rules stay
	// in their existing validators. Pinned recovery NEVER regenerates source.
	b := cfg.Bootstrap
	for _, p := range []string{b.InputRoot, b.AgentPath, b.PrivateRoot, b.SavedWorkingRoot, b.PublicationRoot, b.MetadataDirectory} {
		if !path.IsAbs(p) || p == "/" || path.Clean(p) != p || strings.ContainsAny(p, "\x00\r\n\\") {
			return nil, errors.New("canonical absolute bootstrap paths required")
		}
	}
	if err = b.AgentArtifact.Validate(); err != nil {
		return nil, err
	}
	if b.AgentArtifact.Size < 1 || b.AgentVersion == "" || len(b.AgentVersion) > 256 || strings.ContainsRune(b.AgentVersion, 0) || len(b.Runtimes) == 0 || b.DeploymentBudgetBytes <= 0 || b.MaxArtifactBytes <= 0 || b.MaxArtifactBytes == math.MaxInt64 {
		return nil, errors.New("explicit bootstrap build/storage/artifact limits required")
	}
	if cfg.InputStaging != nil && b.DeploymentBudgetBytes > plan.Bundle.Bundle.Members[0].Work.Budget.Approval.Baseline.SpoolBytes {
		return nil, errors.New("automatic bootstrap deployment exceeds original baseline")
	}
	var fresh kaggle.PreparedSource
	if cfg.Input != nil && owner.PreparedSource == nil {
		fresh, err = kaggle.GenerateNotebook(plan, cpuBootstrapSpec(cfg, owner.SubmissionKey))
		if err != nil {
			return nil, err
		}
	}
	origin, err := url.Parse(cfg.HTTP.Origin)
	if err != nil || origin.Scheme != "https" || origin.Host == "" || origin.User != nil || origin.RawQuery != "" || origin.Fragment != "" || (origin.Path != "" && origin.Path != "/") {
		return nil, errors.New("explicit CPU service HTTPS origin required")
	}
	ca, err := cpuServiceRead(cfg.HTTP.CAFile, contracts.MaxMetadataBytes, false)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid CPU service CA roots")
	}
	authorization, err := cpuServiceAuthorization(cfg.HTTP.AuthorizationFile)
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots}}
	client := &http.Client{Transport: transport, Timeout: timeout}
	authorize := func(r *http.Request) error {
		if r.URL.Scheme != "https" || r.URL.Host != origin.Host {
			return errors.New("CPU authorization origin mismatch")
		}
		r.Header.Set("Authorization", authorization)
		return nil
	}
	base := kaggle.CPUHTTPConfig{Endpoint: cfg.HTTP.Origin, Client: client, Authorize: authorize, QualifiedInput: nil, Source: fresh, MaxSourceBytes: cfg.HTTP.MaxSourceBytes, MaxOutputBytes: cfg.HTTP.MaxOutputBytes, Owner: cfg.HTTP.Owner, Slug: cfg.HTTP.Slug, Internet: *cfg.HTTP.Internet, DownloadOrigins: cfg.HTTP.DownloadOrigins}
	if cfg.InputStaging != nil {
		base.InputStaging = cfg.InputStaging.value(cfg.Bootstrap.AgentArtifact)
	} else {
		inputSnapshot := cfg.Input.value()
		base.QualifiedInput = &inputSnapshot
	}
	checked := base
	checked.KnownExecution = owner.Execution
	if checked.KnownExecution == nil {
		checked.KnownExecution = owner.CandidateExecution
	}
	if _, err = kaggle.NewCPUHTTP(checked); err != nil {
		transport.CloseIdleConnections()
		return nil, err
	}
	setup := func(_ context.Context, current controller.ManagedSession, p kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		if current.ID != cfg.OwnerID || p.Bundle.BundleDigest != owner.BundleDigest {
			return kaggle.CPUHTTPConfig{}, controller.ErrManagedUnavailable
		}
		result := base
		result.DownloadOrigins = append([]string(nil), base.DownloadOrigins...)
		if pinned == nil && owner.PreparedSource != nil {
			return kaggle.CPUHTTPConfig{}, errors.New("original CPU source pin was not supplied")
		}
		binding := expected
		var input kaggle.ProvisionedCPUInput
		if cfg.InputStaging != nil {
			result.InputStaging = cfg.InputStaging.value(cfg.Bootstrap.AgentArtifact)
			result.QualifiedInput = nil
			result.Source = kaggle.PreparedSource{}
			if current.Phase == controller.ManagedStaging {
				if pinned != nil {
					return kaggle.CPUHTTPConfig{}, errors.New("automatic staging cannot have notebook source")
				}
				return result, nil
			}
			if current.Input == nil || current.Input.Validate() != nil || current.Input.Owner != cfg.InputStaging.Dataset.Owner || current.Input.Slug != cfg.InputStaging.Dataset.Slug || current.Input.Version != 1 {
				return kaggle.CPUHTTPConfig{}, errors.New("automatic source requires the current exact private v1 input")
			}
			if err := kaggle.ValidateCPUStagePlan(p); err != nil {
				return kaggle.CPUHTTPConfig{}, err
			}
			profileDigest, err := contracts.Digest(p.Bundle.Bundle.KaggleCPU.Profile)
			if err != nil {
				return kaggle.CPUHTTPConfig{}, err
			}
			input = kaggle.ProvisionedCPUInput{Ref: *current.Input, BundleDigest: p.Bundle.BundleDigest, ProfileDigest: profileDigest, Inventory: append([]contracts.Artifact(nil), p.Bundle.Bundle.Blobs...)}
			binding, err = kaggle.CPUInputBinding(p, input, current.SubmissionKey)
			if err != nil {
				return kaggle.CPUHTTPConfig{}, err
			}
			binding.PublicationPrefix = prefix
		} else {
			input = cfg.Input.value()
			result.QualifiedInput = &input
		}
		if pinned != nil {
			if pinned.Binding != binding {
				return kaggle.CPUHTTPConfig{}, errors.New("pinned CPU source/input binding differs from supplied configuration")
			}
			result.Source = *pinned
		} else if cfg.InputStaging != nil {
			// Derive renderer values from this claim, never the startup owner.
			// This copy does not change static configuration or staging authority.
			local := cfg
			local.Input = &cpuServiceInput{Ref: input.Ref, BundleDigest: input.BundleDigest, ProfileDigest: input.ProfileDigest, Inventory: input.Inventory}
			var err error
			result.Source, err = kaggle.GenerateNotebook(p, cpuBootstrapSpec(local, current.SubmissionKey))
			if err != nil {
				return kaggle.CPUHTTPConfig{}, err
			}
		}
		provider, err := kaggle.NewCPUHTTP(result)
		if err != nil {
			return kaggle.CPUHTTPConfig{}, err
		}
		if cfg.InputStaging == nil {
			if err = provider.ValidatePreparedIntent(kaggle.SubmissionIntent{Key: current.SubmissionKey, Stage: p, Input: input.Ref}); err != nil {
				return kaggle.CPUHTTPConfig{}, err
			}
		}
		return result, nil
	}
	return &cpuManagedService{ownerID: cfg.OwnerID, interval: interval, setup: setup, close: transport.CloseIdleConnections}, nil
}
