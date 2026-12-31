package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controllerclient"
	"hermes/internal/operatoractions"
)

type outputArchiveResult struct {
	SchemaVersion    int    `json:"schema_version"`
	ActionID         string `json:"action_id"`
	OwnerID          string `json:"owner_id"`
	BundleDigest     string `json:"bundle_digest"`
	ExecutionVersion int64  `json:"execution_version"`
	Archive          string `json:"archive"`
	Directory        string `json:"directory"`
	ArchiveBytes     int64  `json:"archive_bytes"`
	ExpandedBytes    int64  `json:"expanded_bytes"`
	Entries          int64  `json:"entries"`
}

// Preserve error classification without printing URL-bearing transport causes.
type outputArchiveIOError struct{ cause error }

func (e *outputArchiveIOError) Error() string {
	return "output archive transfer incomplete or close failed"
}
func (e *outputArchiveIOError) Unwrap() error { return e.cause }

func runOutputArchiveCommand(ctx context.Context, client *controllerclient.Client, args []string, out io.Writer) (resultErr error) {
	if len(args) != 4 {
		return errors.New("download-output requires ACTION_FILE ACTION_ID LIMITS.json")
	}
	actions, err := operatoractions.Read(args[1])
	if err != nil {
		return err
	}
	var action contracts.DownloadAction
	for _, candidate := range actions.Actions {
		if candidate.ID == args[2] {
			action = candidate
			break
		}
	}
	var limits contracts.OutputArchiveLimits
	if err = readUnitOpsRequest(args[3], &limits); err != nil {
		return err
	}
	request := contracts.OutputArchiveRequest{SchemaVersion: 1, Action: action, Limits: limits}
	if err = request.Validate(); err != nil {
		return err
	}
	destination, err := downloadPrivateDirectory(action.Destination)
	if err != nil {
		return err
	}
	if destination != action.Destination {
		return errors.New("download destination changed from the original canonical directory")
	}
	root, err := os.OpenRoot(destination)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, root.Close()) }()
	if _, err = root.Lstat(action.ID); !os.IsNotExist(err) {
		return errors.New("download destination already contains this action; refusing replacement")
	}
	operation, cancel := context.WithTimeout(ctx, time.Duration(limits.TimeoutSeconds)*time.Second)
	defer cancel()
	var owner controller.ManagedSession
	if err = client.Do(operation, "GET", "/v1/managed-sessions/"+url.PathEscape(action.OwnerID), nil, &owner); err != nil {
		return &outputArchiveIOError{cause: err}
	}
	var expected contracts.FiniteBundleEnvelope
	if err = client.Do(operation, "GET", "/v1/finite/bundle?id="+url.QueryEscape(action.BundleID), nil, &expected); err != nil {
		return &outputArchiveIOError{cause: err}
	}
	current, err := downloadActionFromMetadata(action.OwnerID, action.Destination, owner, expected)
	if err != nil || current.ID != action.ID || current.BundleID != action.BundleID || current.PreparedSourceDigest != action.PreparedSourceDigest {
		return errors.New("download action no longer matches the original bound execution")
	}
	stageName := ".hermes-download-" + agent.ID()
	if err = root.Mkdir(stageName, 0700); err != nil {
		return err
	}
	stagePath := filepath.Join(destination, stageName)
	defer func() {
		if resultErr != nil {
			resultErr = fmt.Errorf("download-output failed; private staging retained at %s: %w", stagePath, resultErr)
		}
	}()
	stage, err := root.OpenRoot(stageName)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, stage.Close()) }()
	fmt.Fprintln(os.Stderr, "Retrieving the original exact-version output archive; no import or action resolution will run.")
	prefix, memoryVersion, archiveBytes, err := receiveOutputArchive(operation, client, request, stage)
	if err != nil {
		return err
	}
	if err = stage.Mkdir(".publication-incomplete", 0700); err != nil {
		return err
	}
	publication, err := stage.OpenRoot(".publication-incomplete")
	if err != nil {
		return err
	}
	raw, err := finiteCLIRegular(stage, "notebook-output.archive")
	if err != nil {
		return errors.Join(err, publication.Close())
	}
	extracted, extractErr := extractManagedOutputArchive(operation, raw, expected, prefix, memoryVersion, limits, publication)
	if err = errors.Join(extractErr, raw.Close(), publication.Close()); err != nil {
		return err
	}
	if err = operation.Err(); err != nil {
		return err
	}
	if err = stage.Rename(".publication-incomplete", "publication"); err != nil {
		return err
	}
	if err = syncOutputArchiveDirectory(stage); err != nil {
		return err
	}
	if err = operation.Err(); err != nil {
		return err
	}
	// Private operator directories are serialized against other manual writes.
	// A competing completed retrieval is nonempty and is never replaced.
	if _, err = root.Lstat(action.ID); !os.IsNotExist(err) {
		return errors.New("download action destination appeared; refusing replacement")
	}
	if err = root.Rename(stageName, action.ID); err != nil {
		return err
	}
	stagePath = filepath.Join(destination, action.ID)
	if err = syncOutputArchiveDirectory(root); err != nil {
		return err
	}
	if err = operation.Err(); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(outputArchiveResult{SchemaVersion: 1, ActionID: action.ID, OwnerID: action.OwnerID, BundleDigest: action.BundleDigest, ExecutionVersion: action.ExecutionVersion, Archive: filepath.Join(stagePath, "notebook-output.archive"), Directory: filepath.Join(stagePath, "publication"), ArchiveBytes: archiveBytes, ExpandedBytes: extracted.ExpandedBytes, Entries: extracted.Entries})
}

func syncOutputArchiveDirectory(root *os.Root) error {
	file, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(file.Sync(), file.Close())
}

func receiveOutputArchive(ctx context.Context, client *controllerclient.Client, request contracts.OutputArchiveRequest, stage *os.Root) (prefix string, memoryVersion int, size int64, resultErr error) {
	body, err := json.Marshal(request)
	if err != nil {
		return "", 0, 0, err
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, client.URL+"/v1/managed-sessions/"+url.PathEscape(request.Action.OwnerID)+"/output-archive", bytes.NewReader(body))
	if err != nil {
		return "", 0, 0, &outputArchiveIOError{cause: err}
	}
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Accept-Encoding", "identity")
	transport := *client.HTTP
	transport.Timeout = time.Duration(request.Limits.TimeoutSeconds) * time.Second
	transport.Jar = nil
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	response, err := transport.Do(r)
	if err != nil {
		return "", 0, 0, &outputArchiveIOError{cause: err}
	}
	defer func() {
		if err := response.Body.Close(); err != nil {
			resultErr = errors.Join(resultErr, &outputArchiveIOError{cause: err})
		}
	}()
	if response.StatusCode != http.StatusOK {
		return "", 0, 0, fmt.Errorf("controller output archive HTTP %d", response.StatusCode)
	}
	prefix = response.Header.Get(contracts.OutputArchivePrefixHeader)
	versions := response.Header.Values(contracts.OutputArchiveMemoryVersionHeader)
	if len(versions) != 0 {
		if len(versions) != 1 || versions[0] != "1" {
			return "", 0, 0, errors.New("unsupported output archive diagnostic version")
		}
		memoryVersion = contracts.MemoryDiagnosticsVersion
	}
	encoding := response.Header.Get("Content-Encoding")
	if len(response.Header.Values(contracts.OutputArchivePrefixHeader)) != 1 || !contracts.ValidPath(prefix) || strings.ContainsAny(prefix, "\r\n") || response.Uncompressed || encoding != "" && !strings.EqualFold(encoding, "identity") || response.ContentLength > request.Limits.MaxArchiveBytes {
		return "", 0, 0, errors.New("invalid bounded output archive response")
	}
	file, err := stage.OpenFile("notebook-output.archive", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return "", 0, 0, err
	}
	size, copyErr := io.Copy(file, io.LimitReader(response.Body, request.Limits.MaxArchiveBytes+1))
	var boundErr error
	if size > request.Limits.MaxArchiveBytes {
		boundErr = errors.New("output archive compressed byte bound exceeded")
	}
	if err = errors.Join(copyErr, boundErr, ctx.Err(), file.Sync(), file.Close()); err != nil {
		return "", 0, size, &outputArchiveIOError{cause: err}
	}
	if len(response.Trailer.Values(contracts.OutputArchiveCompleteTrailer)) != 1 || response.Trailer.Get(contracts.OutputArchiveCompleteTrailer) != "true" {
		return "", 0, size, errors.New("output archive lacks clean controller completion")
	}
	return prefix, memoryVersion, size, nil
}
