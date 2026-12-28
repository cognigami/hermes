package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"strconv"
	"strings"
	"time"

	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
	"hermes/internal/platform"
)

// Standing approval creates new finite rights; it never rewrites an old plan.
// Durations and the optional cumulative seal cap are explicit operator policy.
// Refusal cooldown is independent of that cap and of scientific retry budgets.
type cpuStandingPlan struct {
	ServiceID            string     `json:"service_id"`
	MemberLimit          int        `json:"member_limit"`
	StopAfterMillis      int64      `json:"stop_after_millis,omitzero"`
	TerminateAfterMillis int64      `json:"terminate_after_millis,omitzero"`
	HandoffAfterMillis   int64      `json:"handoff_after_millis,omitzero"`
	DispatchUntil        *time.Time `json:"dispatch_until,omitempty"`
	MaxSealedBatches     *int64     `json:"max_sealed_batches,omitempty"`
}

func (s *cpuStandingPlan) UnmarshalJSON(data []byte) error {
	type plain cpuStandingPlan
	var value plain
	if err := contracts.Decode(bytes.NewReader(data), &value); err != nil {
		return err
	}
	result := cpuStandingPlan(value)
	request := result.request(contracts.Hash(nil), 1)
	if err := request.Validate(); err != nil {
		return err
	}
	if err := contracts.ValidateClockFields(data, request.ExecutionClocksOmitted(), "stop_after_millis", "terminate_after_millis", "handoff_after_millis"); err != nil {
		return err
	}
	*s = result
	return nil
}

func (s cpuStandingPlan) request(digest string, ordinal int64) contracts.StandingCPUPlanRequest {
	return contracts.StandingCPUPlanRequest{
		SchemaVersion: contracts.Version, ServiceID: s.ServiceID, Ordinal: ordinal,
		ConfigurationDigest: digest, MemberLimit: s.MemberLimit,
		StopAfterMillis: s.StopAfterMillis, TerminateAfterMillis: s.TerminateAfterMillis,
		HandoffAfterMillis: s.HandoffAfterMillis, DispatchUntil: s.DispatchUntil,
		MaxSealedBatches: s.MaxSealedBatches,
	}
}

func (prepared *cpuPreparedService) bindStandingOwner(ctx context.Context, c *controller.Controller, ownerID string) (*cpuManagedService, error) {
	provenance, err := c.StandingKaggleCPUOwner(ctx, ownerID)
	if err != nil {
		return nil, err
	}
	if prepared.cfg.StandingPlan == nil || provenance.ServiceID != prepared.cfg.StandingPlan.ServiceID || provenance.ConfigurationDigest != prepared.standingDigest {
		return nil, errors.New("standing owner does not match its original approved template")
	}
	cfg, err := renderStandingCPU(prepared.cfg, provenance.Ordinal)
	if err != nil {
		return nil, err
	}
	cfg.OwnerID, cfg.StandingPlan = ownerID, nil
	base := prepared.base
	base.Owner, base.Slug = cfg.HTTP.Owner, cfg.HTTP.Slug
	base.InputStaging = cfg.InputStaging.value(cfg.Bootstrap.AgentArtifact)
	local := &cpuPreparedService{cfg: cfg, base: base, interval: prepared.interval, close: prepared.close}
	// This is pure metadata binding under the admitted managed-operation
	// lifetime. Let the short SQL snapshots finish; keep the original context
	// for setup/provider/artifact I/O below, never turn rollback into shutdown.
	return local.bind(context.WithoutCancel(ctx), c, ownerID)
}

func (prepared *cpuPreparedService) standingSetup(c *controller.Controller) controller.ManagedCPUSetup {
	return func(ctx context.Context, owner controller.ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		bound, err := prepared.bindStandingOwner(ctx, c, owner.ID)
		if err != nil {
			return kaggle.CPUHTTPConfig{}, err
		}
		return bound.setup(ctx, owner, plan, pinned)
	}
}

func (entry *cpuServiceEntry) runStanding(ctx context.Context, c *controller.Controller) error {
	width, err := c.ManagedCPUServiceWidth(ctx)
	if err != nil {
		return err
	}
	if width < 1 || width > 16 {
		return errors.New("invalid approved CPU transfer width")
	}
	running, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, width+1)
	for i := 0; i < width; i++ {
		go func() {
			results <- c.RunStandingKaggleCPUSessions(running, entry.prepared.cfg.StandingPlan.ServiceID, entry.prepared.standingSetup(c), entry.prepared.interval)
		}()
	}
	go func() { results <- entry.issueStanding(running, c) }()
	var failures error
	for i := 0; i < width+1; i++ {
		err := <-results
		cancel()
		if err != nil && !platform.IsPureCancellation(err) {
			failures = errors.Join(failures, err)
		}
	}
	if failures != nil {
		return failures
	}
	return ctx.Err()
}

func (entry *cpuServiceEntry) issueStanding(ctx context.Context, c *controller.Controller) error {
	if entry.prepared.cfg.RecoveryOnly {
		// This controller-local rollout switch grants no new seal or ordinal.
		// Existing standing workers still observe/collect their original owners.
		<-ctx.Done()
		return ctx.Err()
	}
	standing := entry.prepared.cfg.StandingPlan
	ticker := time.NewTicker(entry.prepared.interval)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		state, err := c.StandingKaggleCPUState(ctx, standing.ServiceID)
		if err != nil {
			return err
		}
		if state.LatestOrdinal == math.MaxInt64 {
			return errors.New("standing CPU sequence exhausted")
		}
		request := standing.request(entry.prepared.standingDigest, state.LatestOrdinal+1)
		_, err = c.IssueStandingKaggleCPU(context.WithoutCancel(ctx), entry.managed, request)
		if err == controller.ErrStandingCPUComplete {
			log.Printf("standing CPU approval %q complete; existing owners continue recovery", standing.ServiceID)
			<-ctx.Done()
			return ctx.Err()
		}
		if err != nil && !cpuPlanWaitError(err) {
			return fmt.Errorf("standing CPU issuance failed: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func cpuStandingConfigurationDigest(cfg cpuServiceConfig) (string, error) {
	// This contains protected-file PATHS, not their contents. It is a static
	// configuration fingerprint, never a source/credential discovery mechanism.
	// Recovery-only stops fresh issuance without changing any old template,
	// source bytes, approval identity or original execution rights.
	cfg.RecoveryOnly = false
	return contracts.Digest(cfg)
}

func cpuStandingScalar(value, sequence, dataset string, allowDataset bool) (string, error) {
	value = strings.ReplaceAll(value, "{sequence}", sequence)
	if allowDataset {
		value = strings.ReplaceAll(value, "{dataset_slug}", dataset)
	}
	if strings.ContainsAny(value, "{}") {
		return "", errors.New("unsupported standing CPU template token")
	}
	return value, nil
}

// renderStandingCPU expands only explicit identity/path fields. There is no
// whole-JSON template evaluation, shell, credential substitution or path fallback.
func renderStandingCPU(cfg cpuServiceConfig, ordinal int64) (cpuServiceConfig, error) {
	if cfg.StandingPlan == nil || cfg.InputStaging == nil || cfg.Bootstrap == nil || cfg.HTTP == nil || ordinal < 1 {
		return cpuServiceConfig{}, errors.New("standing CPU requires explicit automatic input and bootstrap templates")
	}
	if strings.Count(cfg.HTTP.Slug, "{sequence}") != 1 || strings.Count(cfg.InputStaging.Dataset.Slug, "{sequence}") != 1 || !strings.Contains(cfg.Bootstrap.InputRoot, "{dataset_slug}") {
		return cpuServiceConfig{}, errors.New("standing notebook/dataset slugs require one sequence token and input root requires dataset_slug")
	}
	sequence := strconv.FormatInt(ordinal, 10)
	result := cfg
	httpConfig := *cfg.HTTP
	input := *cfg.InputStaging
	input.UploadOrigins = append([]string(nil), cfg.InputStaging.UploadOrigins...)
	bootstrap := *cfg.Bootstrap
	bootstrap.Runtimes = append([]agent.FiniteRuntimeBinding(nil), cfg.Bootstrap.Runtimes...)
	httpConfig.DownloadOrigins = append([]string(nil), cfg.HTTP.DownloadOrigins...)
	var err error
	if input.Dataset.Slug, err = cpuStandingScalar(input.Dataset.Slug, sequence, "", false); err != nil {
		return cpuServiceConfig{}, err
	}
	if input.Dataset.Title, err = cpuStandingScalar(input.Dataset.Title, sequence, "", false); err != nil {
		return cpuServiceConfig{}, err
	}
	if httpConfig.Slug, err = cpuStandingScalar(httpConfig.Slug, sequence, "", false); err != nil {
		return cpuServiceConfig{}, err
	}
	for _, value := range []string{httpConfig.Owner, httpConfig.Origin, httpConfig.CAFile, httpConfig.AuthorizationFile, input.Dataset.Owner, input.Dataset.LicenseName, bootstrap.AgentVersion, bootstrap.SavedWorkingRoot, cfg.StandingPlan.ServiceID} {
		if strings.ContainsAny(value, "{}") {
			return cpuServiceConfig{}, errors.New("standing tokens are limited to explicit identity/path fields")
		}
	}
	for _, origin := range append(append([]string(nil), input.UploadOrigins...), httpConfig.DownloadOrigins...) {
		if strings.ContainsAny(origin, "{}") {
			return cpuServiceConfig{}, errors.New("standing origins cannot be templated")
		}
	}
	for _, value := range []*string{&bootstrap.InputRoot, &bootstrap.AgentPath, &bootstrap.PrivateRoot, &bootstrap.PublicationRoot, &bootstrap.MetadataDirectory} {
		if *value, err = cpuStandingScalar(*value, sequence, input.Dataset.Slug, true); err != nil {
			return cpuServiceConfig{}, err
		}
	}
	for i := range bootstrap.Runtimes {
		runtime := &bootstrap.Runtimes[i]
		runtime.Argv = append([]string(nil), runtime.Argv...)
		runtime.SupportPaths = make(map[string]string, len(cfg.Bootstrap.Runtimes[i].SupportPaths))
		for digest, location := range cfg.Bootstrap.Runtimes[i].SupportPaths {
			runtime.SupportPaths[digest] = location
		}
		if len(runtime.Argv) == 0 {
			return cpuServiceConfig{}, errors.New("standing runtime executable path required")
		}
		if runtime.Argv[0], err = cpuStandingScalar(runtime.Argv[0], sequence, input.Dataset.Slug, true); err != nil {
			return cpuServiceConfig{}, err
		}
		for _, argument := range runtime.Argv[1:] {
			if strings.ContainsAny(argument, "{}") {
				return cpuServiceConfig{}, errors.New("standing non-path runtime arguments cannot be templated")
			}
		}
		for j := range runtime.SupportPaths {
			if runtime.SupportPaths[j], err = cpuStandingScalar(runtime.SupportPaths[j], sequence, input.Dataset.Slug, true); err != nil {
				return cpuServiceConfig{}, err
			}
		}
	}
	result.HTTP, result.InputStaging, result.Bootstrap = &httpConfig, &input, &bootstrap
	return result, nil
}
