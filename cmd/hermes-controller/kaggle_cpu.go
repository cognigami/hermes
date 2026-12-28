package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"

	"hermes/internal/contracts"
	"hermes/internal/controller"

	"golang.org/x/sys/unix"
)

type kaggleCPUPlanningConfig struct {
	profile      contracts.KaggleCPUProfile
	templateHost string
	runtimes     []contracts.FiniteRuntimeRef
	managed      controller.ManagedConfig
	retryPolicy  *controller.OrdinaryInterruptedRetryPolicy
}

// The file is a local, upfront deployment approval, not a plan request. The
// controller owns all profile/template/catalog/target semantic validation.
func loadKaggleCPUPlanningConfig(source io.Reader) (kaggleCPUPlanningConfig, error) {
	var result kaggleCPUPlanningConfig
	var envelope struct {
		SchemaVersion            int                           `json:"schema_version"`
		Profile                  *contracts.KaggleCPUProfile   `json:"profile"`
		PolicyHostTemplateID     string                        `json:"policy_host_template_id"`
		ApprovedRuntimes         *[]contracts.FiniteRuntimeRef `json:"approved_runtimes"`
		MaxUnitsPerAssignment    json.RawMessage               `json:"max_units_per_assignment,omitempty"`
		OrdinaryInterruptedRetry json.RawMessage               `json:"ordinary_interrupted_retry,omitempty"`
		Managed                  *struct {
			MaxSessions       int `json:"max_sessions"`
			WorkersPerSession int `json:"workers_per_session"`
		} `json:"managed"`
	}
	if err := contracts.Decode(source, &envelope); err != nil {
		return result, err
	}
	if envelope.SchemaVersion != 1 || envelope.Profile == nil || envelope.PolicyHostTemplateID == "" || envelope.ApprovedRuntimes == nil || len(*envelope.ApprovedRuntimes) > contracts.MaxFiniteMembers || envelope.Managed == nil {
		return result, errors.New("invalid local Kaggle CPU planning configuration envelope")
	}
	result.managed = controller.ManagedConfig{MaxSessions: envelope.Managed.MaxSessions, WorkersPerSession: envelope.Managed.WorkersPerSession}
	if len(envelope.MaxUnitsPerAssignment) != 0 {
		if err := contracts.Decode(bytes.NewReader(envelope.MaxUnitsPerAssignment), &result.managed.MaxUnitsPerAssignment); err != nil {
			return result, err
		}
		if result.managed.MaxUnitsPerAssignment < 1 || result.managed.MaxUnitsPerAssignment > 64 {
			return result, errors.New("max_units_per_assignment must be between 1 and 64")
		}
	}
	if err := result.managed.Validate(); err != nil {
		return kaggleCPUPlanningConfig{}, err
	}
	if len(envelope.OrdinaryInterruptedRetry) != 0 {
		var policy controller.OrdinaryInterruptedRetryPolicy
		if err := contracts.Decode(bytes.NewReader(envelope.OrdinaryInterruptedRetry), &policy); err != nil {
			return kaggleCPUPlanningConfig{}, err
		}
		result.retryPolicy = &policy
	}
	result.profile = *envelope.Profile
	result.templateHost = envelope.PolicyHostTemplateID
	result.runtimes = *envelope.ApprovedRuntimes
	return result, nil
}

func configureKaggleCPUPlanning(ctx context.Context, c *controller.Controller, path string) (*controller.ManagedConfig, error) {
	if path == "" {
		return nil, nil
	} // No prior instance's approval is restored.
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	source := os.NewFile(uintptr(fd), path)
	defer source.Close()
	info, err := source.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("Kaggle CPU planning config must be a regular file")
	}
	cfg, err := loadKaggleCPUPlanningConfig(source)
	if err != nil {
		return nil, err
	}
	if err = c.ConfigureKaggleCPUPlanning(ctx, cfg.profile, cfg.templateHost, cfg.runtimes); err != nil {
		return nil, err
	}
	if err = c.ConfigureOrdinaryInterruptedRetryPolicy(ctx, cfg.retryPolicy); err != nil {
		return nil, err
	}
	// Return an owned scalar snapshot, not a reference into a caller/file object.
	managed := cfg.managed
	return &managed, nil
}
