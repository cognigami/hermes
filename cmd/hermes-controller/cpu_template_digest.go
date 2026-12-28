package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	"hermes/internal/contracts"
)

// Pure local preview for enrolling a future exact standing source scope before
// the daemon starts. This is not startup/provider qualification. Only the named
// bounded config is read; credential contents, root and provider are untouched.
func runCPUTemplateDigestCommand(args []string, out io.Writer) (bool, error) {
	if len(args) == 0 || args[0] != "cpu-template-digest" {
		return false, nil
	}
	if len(args) != 2 {
		return true, errors.New("cpu-template-digest requires one absolute CPU service configuration path")
	}
	body, err := cpuServiceRead(args[1], contracts.MaxMetadataBytes, false)
	if err != nil {
		return true, &cpuTemplateDigestError{cause: err}
	}
	var cfg cpuServiceConfig
	if err = contracts.Decode(bytes.NewReader(body), &cfg); err != nil {
		return true, &cpuTemplateDigestError{cause: err}
	}
	if cfg.SchemaVersion != contracts.Version || cfg.StandingPlan == nil {
		return true, errors.New("one versioned standing CPU template required")
	}
	digest, err := cpuStandingConfigurationDigest(cfg)
	if err != nil {
		return true, &cpuTemplateDigestError{cause: err}
	}
	_, err = fmt.Fprintln(out, digest)
	return true, err
}

type cpuTemplateDigestError struct{ cause error }

func (e *cpuTemplateDigestError) Error() string {
	return "CPU template digest input unavailable or invalid"
}
func (e *cpuTemplateDigestError) Unwrap() error { return e.cause }
