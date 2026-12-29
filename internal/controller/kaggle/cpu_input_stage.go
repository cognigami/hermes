package kaggle

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net"
	"net/url"
	"os"
	"path"
	"reflect"
	"time"

	"hermes/internal/contracts"
)

var ErrCPUInputUnresolved = errors.New("CPU input staging remains unresolved; effects must not be repeated")

// Trusted library setup only, not a request, CLI surface or live-qualified
// dataset contract. The controller supplies its original manifest/checkpoint
// and protected persistence/catalog callbacks before constructing CPUHTTP.
type CPUInputStagingConfig struct {
	Agent          contracts.Artifact
	Dataset        CPUInputDatasetSpec
	UploadOrigins  []string
	Manifest       CPUInputManifest
	Checkpoint     CPUInputCheckpoint
	SaveCheckpoint func(context.Context, CPUInputCheckpoint) (CPUInputCheckpoint, error)
	OpenArtifact   func(context.Context, contracts.Artifact) (*os.File, error)
}

func (c CPUInputStagingConfig) clone() CPUInputStagingConfig {
	c.UploadOrigins = append([]string(nil), c.UploadOrigins...)
	c.Manifest.Files = append([]CPUInputFile(nil), c.Manifest.Files...)
	c.Checkpoint = c.Checkpoint.Clone()
	return c
}
func cpuInputOrigin(value string) (string, bool) {
	u, err := url.Parse(value)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" || u.Path != "" && u.Path != "/" {
		return "", false
	}
	return u.Scheme + "://" + u.Host, true
}
func (c CPUInputStagingConfig) validate(plan StagePlan) error {
	if err := ValidateCPUStagePlan(plan); err != nil {
		return err
	}
	if err := c.Manifest.Validate(plan, c.Agent); err != nil {
		return err
	}
	if err := c.Checkpoint.Validate(c.Manifest); err != nil {
		return err
	}
	if c.Dataset != c.Checkpoint.Dataset || c.SaveCheckpoint == nil || c.OpenArtifact == nil || len(c.UploadOrigins) == 0 {
		return errors.New("original input dataset, protected callbacks and explicit upload origins required")
	}
	for _, origin := range c.UploadOrigins {
		if _, ok := cpuInputOrigin(origin); !ok {
			return errors.New("invalid explicitly approved input upload origin")
		}
	}
	return nil
}

// A caller must join this owned step before releasing controller authority.
// Metadata for an already admitted effect must survive cancellation; actual
// HTTP/file IO and guards for every NEW effect retain the original context.
func (c CPUInputStagingConfig) save(ctx context.Context, previous, proposed CPUInputCheckpoint) (CPUInputCheckpoint, error) {
	if err := proposed.ValidateNext(previous, c.Manifest); err != nil {
		return previous, err
	}
	expected := proposed.Clone()
	returned, err := c.SaveCheckpoint(context.WithoutCancel(ctx), expected.Clone())
	if err != nil {
		return previous, &cpuInputHTTPError{cause: &CPUInputLocalError{cause: err}}
	}
	returned = returned.Clone()
	if err := returned.ValidateNext(previous, c.Manifest); err != nil {
		return previous, err
	}
	if !reflect.DeepEqual(returned, expected) {
		return previous, errors.New("input checkpoint callback changed proposed progress")
	}
	return returned, nil
}
func cpuInputMayEffect(ctx context.Context, plan StagePlan) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, member := range plan.Bundle.Bundle.Members {
		if !member.Work.Assignment.ExecutionClocksOmitted() && !time.Now().Before(member.Work.Assignment.StopNewUnitsAt) {
			return ErrCPUInputUnresolved
		}
	}
	return nil
}
func cpuInputUnknown(cause error) error {
	if cause == nil {
		return ErrCPUInputUnresolved
	}
	return errors.Join(ErrCPUInputUnresolved, cause)
}

// An automatic provider snapshot admits exactly one owned step, including when
// its outcome is unknown. A later managed claim must construct a fresh provider
// from its protected checkpoint; reusing this stale snapshot cannot retry effects.
func (p *CPUHTTP) stageCPUInput(ctx context.Context, plan StagePlan) (result StageResult, resultErr error) {
	result = StageResult{Key: plan.Key, BundleDigest: plan.Bundle.BundleDigest}
	if !p.inputStageUsed.CompareAndSwap(false, true) {
		return result, ErrCPUInputUnresolved
	}
	defer func() { result.RetryAfter = cpuRemoteRetryAfter(resultErr) }()
	if err := ctx.Err(); err != nil {
		return result, err
	}
	c := p.cfg.InputStaging.clone()
	if err := c.validate(plan); err != nil {
		return result, err
	}
	state := c.Checkpoint.Clone()
	for i, file := range c.Manifest.Files {
		if state.Uploads[i].Complete {
			continue
		}
		// A previous call's started/known-but-incomplete upload is UNKNOWN.
		// There is no qualified replay, replacement, probe, TTL or resume path.
		if state.Uploads[i].Started {
			return result, ErrCPUInputUnresolved
		}
		if err := cpuInputMayEffect(ctx, plan); err != nil {
			return result, err
		}
		next := state.Clone()
		next.Uploads[i].Started = true
		var err error
		state, err = c.save(ctx, state, next)
		if err != nil {
			return result, err
		}
		if err = cpuInputMayEffect(ctx, plan); err != nil {
			return result, err
		}
		handle, startErr := p.startCPUInputBlobOnce(ctx, path.Base(file.Path), file.Artifact)
		if validCPUInputUploadHandle(handle.Token, handle.CreateURL) {
			next = state.Clone()
			next.Uploads[i].Token, next.Uploads[i].CreateURL = handle.Token, handle.CreateURL
			state, err = c.save(ctx, state, next)
			if err != nil {
				return result, errors.Join(startErr, err)
			}
		} else {
			return result, cpuInputUnknown(startErr)
		}
		// A valid handle accompanying an independent response-close error is
		// retained above, but ANY failure prohibits this call's PUT.
		if startErr != nil {
			return result, cpuInputUnknown(startErr)
		}
		location, _ := url.Parse(handle.CreateURL)
		approved := ""
		for _, candidate := range c.UploadOrigins {
			origin, _ := cpuInputOrigin(candidate)
			if origin == location.Scheme+"://"+location.Host {
				approved = candidate
				break
			}
		}
		if approved == "" {
			return result, ErrCPUInputUnresolved
		}
		if err = cpuInputMayEffect(ctx, plan); err != nil {
			return result, err
		}
		owned, openErr := c.OpenArtifact(ctx, file.Artifact)
		if openErr != nil {
			// The controller callback may return the original context's exact
			// cancellation before opening. Other callback failures are local.
			if openErr != ctx.Err() {
				openErr = &CPUInputLocalError{cause: openErr}
			}
			if owned != nil {
				if closeErr := owned.Close(); closeErr != nil {
					openErr = errors.Join(openErr, &CPUInputLocalError{cause: closeErr})
				}
			}
			return result, &cpuInputHTTPError{cause: openErr}
		}
		if owned == nil {
			return result, errors.New("input catalog callback returned no owned file")
		}
		if err = cpuInputMayEffect(ctx, plan); err != nil {
			if closeErr := owned.Close(); closeErr != nil {
				err = errors.Join(err, &CPUInputLocalError{cause: closeErr})
			}
			return result, err
		}
		put, putErr := putCPUInputBlobOnce(ctx, p.client, handle.CreateURL, approved, file.Artifact, owned)
		if putErr != nil {
			// Log only one-shot failure facts, never an error/target string. Read
			// counts are local consumption, not remote delivery or commit proof.
			var networkError net.Error
			timedOut := errors.As(putErr, &networkError) && networkError.Timeout()
			contextError := ctx.Err()
			log.Printf("operation=input_upload_put http_response_received=%t http_status=%d source_bytes_read=%d source_bytes_expected=%d net_error_timeout=%t canceled=%t deadline_exceeded=%t context_canceled=%t context_deadline_exceeded=%t do_error=%t eof_qualified=%t source_error=%t file_close_error=%t response_close_error=%t",
				put.Status != 0, put.Status, put.BytesRead, file.Artifact.Size, timedOut,
				errors.Is(putErr, context.Canceled), errors.Is(putErr, context.DeadlineExceeded),
				contextError == context.Canceled, contextError == context.DeadlineExceeded,
				put.DoError, put.EOFQualified, put.SourceError, put.FileCloseError, put.ResponseCloseError)
			return result, cpuInputUnknown(&CPUInputPUTError{
				DoError: put.DoError, EOFQualified: put.EOFQualified, SourceError: put.SourceError,
				FileCloseError: put.FileCloseError, ResponseCloseError: put.ResponseCloseError, cause: putErr,
			})
		}
		if (put.Status != 200 && put.Status != 201) || put.BytesRead != file.Artifact.Size {
			return result, ErrCPUInputUnresolved
		}
		// Proposed completion semantics, NOT a live-qualified server promise.
		next = state.Clone()
		next.Uploads[i].Complete = true
		state, err = c.save(ctx, state, next)
		if err != nil {
			return result, err
		}
	}
	if !state.CreateAcknowledged {
		if state.DatasetCreateStarted {
			// The validated original checkpoint proves every upload completed
			// before this create intent. Observe only that exact namespace:
			// readiness may be recoverable even when the create reply was lost.
			// This does not acknowledge or repeat the unknown create effect.
			return p.inspectCPUInput(ctx, c, result)
		}
		if err := cpuInputMayEffect(ctx, plan); err != nil {
			return result, err
		}
		next := state.Clone()
		next.DatasetCreateStarted = true
		var err error
		state, err = c.save(ctx, state, next)
		if err != nil {
			return result, err
		}
		if err = cpuInputMayEffect(ctx, plan); err != nil {
			return result, err
		}
		created, createErr := p.createCPUInputDatasetOnce(ctx, c.Manifest, state)
		expected := c.Dataset.Owner + "/" + c.Dataset.Slug
		canonicalURL := "https://www.kaggle.com/datasets/" + expected
		exactURL := created.URL != nil && *created.URL == canonicalURL
		// Retain the legacy exact ref. The observed /datasets/ form requires
		// its independently matching canonical URL; status remains opaque.
		positiveRef := created.Ref != nil && (*created.Ref == expected && (created.URL == nil || exactURL) || *created.Ref == "/datasets/"+expected && exactURL)
		positive := positiveRef && (created.Error == nil || *created.Error == "") && len(created.InvalidTags) == 0
		if !positive {
			return result, cpuInputUnknown(createErr)
		}
		next = state.Clone()
		next.CreateAcknowledged = true
		state, err = c.save(ctx, state, next)
		if err != nil {
			return result, errors.Join(createErr, err)
		}
		if createErr != nil {
			return result, cpuInputUnknown(createErr)
		}
	}
	return p.inspectCPUInput(ctx, c, result)
}

// Observed wire values distinguish version-history "Ready" from the status
// RPC's raw "READY". Exact private-v1 metadata and file inventory are still
// not proof of the notebook's mounted version or file contents.
func (p *CPUHTTP) inspectCPUInput(ctx context.Context, c CPUInputStagingConfig, result StageResult) (StageResult, error) {
	owner, slug := c.Dataset.Owner, c.Dataset.Slug
	expected := owner + "/" + slug
	metadata, err := p.getCPUInputDataset(ctx, owner, slug)
	if err != nil {
		return result, cpuInputUnknown(err)
	}
	if metadata.ID == nil || *metadata.ID <= 0 || metadata.Ref == nil || *metadata.Ref != expected || metadata.IsPrivate == nil || !*metadata.IsPrivate || metadata.CurrentVersionNumber == nil || *metadata.CurrentVersionNumber != 1 || metadata.OwnerRef != nil && *metadata.OwnerRef != owner {
		return result, ErrCPUInputUnresolved
	}
	result.Input = &Ref{Owner: owner, Slug: slug, Version: 1, Private: true}
	readyVersion := false
	for _, version := range metadata.Versions {
		if version.VersionNumber != nil && *version.VersionNumber == 1 {
			if readyVersion || version.Status == nil || *version.Status != "Ready" {
				return result, ErrCPUInputUnresolved
			}
			readyVersion = true
		}
	}
	if !readyVersion {
		return result, ErrCPUInputUnresolved
	}
	status, err := p.getCPUInputDatasetStatus(ctx, owner, slug)
	if err != nil {
		return result, cpuInputUnknown(err)
	}
	if !bytes.Equal(bytes.TrimSpace(status.RawStatus), []byte(`"READY"`)) {
		return result, ErrCPUInputUnresolved
	}
	files := map[string]contracts.Artifact{}
	for _, file := range c.Manifest.Files {
		files[file.Path] = file.Artifact
	}
	seen := map[string]bool{}
	cursors := map[string]bool{"": true}
	cursor := ""
	for page := 0; page <= len(c.Manifest.Files); page++ {
		listed, err := p.listCPUInputDatasetFiles(ctx, owner, slug, 1, cursor, MaxOutputEntries)
		if err != nil {
			return result, cpuInputUnknown(err)
		}
		if listed.ErrorMessage != nil && *listed.ErrorMessage != "" {
			return result, ErrCPUInputUnresolved
		}
		for _, file := range listed.DatasetFiles {
			if file.Name == nil || file.TotalBytes == nil || file.OwnerRef != nil && *file.OwnerRef != owner || file.DatasetRef != nil && *file.DatasetRef != expected {
				return result, ErrCPUInputUnresolved
			}
			artifact, known := files[*file.Name]
			if !known || seen[*file.Name] || *file.TotalBytes != artifact.Size {
				return result, ErrCPUInputUnresolved
			}
			seen[*file.Name] = true
		}
		next := ""
		if listed.NextPageToken != nil {
			next = *listed.NextPageToken
		}
		if next == "" {
			if len(seen) != len(files) {
				return result, ErrCPUInputUnresolved
			}
			result.Ready = true
			return result, nil
		}
		if cursors[next] {
			return result, ErrCPUInputUnresolved
		}
		cursors[next] = true
		cursor = next
	}
	return result, ErrCPUInputUnresolved
}
