package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controllerclient"
	"hermes/internal/operatoractions"
)

func downloadOwnedUID(uid uint32) bool { return uid == uint32(os.Getuid()) }
func downloadPrivateDirectory(path string) (string, error) {
	return operatoractions.PrivateDirectory(path)
}
func saveDownloadAction(path string, action contracts.DownloadAction) error {
	return operatoractions.Add(path, action)
}

func downloadActionFromMetadata(id, destination string, owner controller.ManagedSession, envelope contracts.FiniteBundleEnvelope) (contracts.DownloadAction, error) {
	var action contracts.DownloadAction
	if owner.ID != id || owner.ProviderKind != "kaggle_cpu4_planned" || owner.Execution == nil || owner.Execution.Validate() != nil || owner.PreparedSource == nil || owner.PreparedSource.Size < 0 || owner.PreparedSource.Size > 1<<20 {
		return action, errors.New("verified exact CPU execution and original source pin are required")
	}
	if err := envelope.Validate(); err != nil {
		return action, err
	}
	identity := (contracts.KaggleCPUPlanRequest{BundleID: envelope.Bundle.BundleID}).Identity()
	if envelope.Bundle.KaggleCPU == nil || envelope.Bundle.KaggleCPU.OwnerID != id || identity.OwnerID != id || envelope.Bundle.WorkerID != identity.WorkerID || envelope.Bundle.SessionID != identity.SessionID || envelope.Bundle.HostID != identity.HostID || owner.BundleID != envelope.Bundle.BundleID || owner.BundleDigest != envelope.BundleDigest {
		return action, errors.New("managed download metadata identity mismatch")
	}
	page, err := contracts.SavedOutputsPage(owner.Execution.Owner, owner.Execution.Slug)
	if err != nil {
		return action, err
	}
	unknown := false
	action = contracts.DownloadAction{Kind: "manual_saved_outputs", OwnerID: id, BundleID: owner.BundleID, BundleDigest: owner.BundleDigest, PreparedSourceDigest: owner.PreparedSource.Digest, ExecutionOwner: owner.Execution.Owner, ExecutionSlug: owner.Execution.Slug, ExecutionVersion: owner.Execution.Version, ExecutionPrivate: owner.Execution.Private, NotebookURL: page, Destination: destination, InventoryKnown: &unknown, NeededOutputs: nil, ReasonCode: "operator_requested", HumanState: "outstanding"}
	action.ID = action.Identity()
	return action, action.Validate()
}
func runDownloadCommand(ctx context.Context, client *controllerclient.Client, args []string, out io.Writer) (bool, error) {
	if len(args) == 0 {
		return false, nil
	}
	if args[0] == "download-output" {
		return true, runOutputArchiveCommand(ctx, client, args, out)
	}
	if args[0] != "request-download" {
		return false, nil
	}
	if len(args) != 4 || args[1] == "" || len(args[1]) > 256 || strings.ContainsAny(args[1], "/\x00\r\n") {
		return true, errors.New("request-download requires OWNER_ID DESTINATION_DIR ACTION_FILE")
	}
	destination, err := downloadPrivateDirectory(args[2])
	if err != nil {
		return true, err
	}
	if !filepath.IsAbs(args[3]) || filepath.Clean(args[3]) != args[3] || strings.ContainsAny(args[3], "\x00\r\n") {
		return true, errors.New("canonical absolute action-file path required")
	}
	var owner controller.ManagedSession
	if err = client.Do(ctx, "GET", "/v1/managed-sessions/"+url.PathEscape(args[1]), nil, &owner); err != nil {
		return true, err
	}
	if owner.ID != args[1] || owner.Execution == nil {
		return true, errors.New("verified original managed execution required")
	}
	var envelope contracts.FiniteBundleEnvelope
	if err = client.Do(ctx, "GET", "/v1/finite/bundle?id="+url.QueryEscape(owner.BundleID), nil, &envelope); err != nil {
		return true, err
	}
	action, err := downloadActionFromMetadata(args[1], destination, owner, envelope)
	if err != nil {
		return true, err
	}
	var ack contracts.FiniteImportAck
	if err = client.Do(ctx, "GET", "/v1/finite/ack?bundle="+url.QueryEscape(owner.BundleDigest), nil, &ack); err != nil {
		return true, err
	}
	merged, err := mergeFiniteAck(envelope, contracts.FiniteImportAck{}, ack)
	if err != nil {
		return true, err
	}
	allFinal := len(merged.Members) == len(envelope.Bundle.Members)
	for _, member := range merged.Members {
		allFinal = allFinal && member.FinalDigest != ""
	}
	if allFinal {
		_, err = fmt.Fprintln(out, "No download request: all original final inventories already ingressed.")
		return true, err
	}
	if err = saveDownloadAction(args[3], action); err != nil {
		return true, err
	}
	_, err = fmt.Fprintf(out, "Notebook: %s\nVersion: %d\nDestination: %s\nRequests: %s\n", action.NotebookURL, action.ExecutionVersion, action.Destination, args[3])
	return true, err
}
