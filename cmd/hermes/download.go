package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controller"
)

func downloadOwnedUID(uid uint32) bool { return uid == uint32(os.Getuid()) }
func downloadPrivateDirectory(path string) (string, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || strings.ContainsAny(path, "\x00\r\n") {
		return "", errors.New("canonical absolute private local directory required")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
		return "", errors.New("download directory must be a real private directory")
	}
	directory, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer directory.Close()
	var stat unix.Stat_t
	if err = unix.Fstat(int(directory.Fd()), &stat); err != nil {
		return "", err
	}
	if !downloadOwnedUID(stat.Uid) {
		return "", errors.New("download directory must belong to the current operator")
	}
	return filepath.EvalSymlinks(path)
}
func downloadPrivateFile(file *os.File) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	var stat unix.Stat_t
	if err = unix.Fstat(int(file.Fd()), &stat); err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || !downloadOwnedUID(stat.Uid) {
		return errors.New("download action/lock must be a current-operator regular 0600 file")
	}
	return nil
}
func saveDownloadAction(path string, action contracts.DownloadAction) error {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || strings.ContainsAny(path, "\x00\r\n") {
		return errors.New("canonical absolute action-file path required")
	}
	parent, err := downloadPrivateDirectory(filepath.Dir(path))
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer root.Close()
	name := filepath.Base(path)
	lock, err := root.OpenFile(name+".lock", os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err = downloadPrivateFile(lock); err != nil {
		return err
	}
	if info, e := lock.Stat(); e != nil || info.Size() != 0 {
		return errors.New("download action lock must be empty")
	}
	if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return errors.New("download action file is currently locked")
	}
	file := contracts.DownloadActions{SchemaVersion: 1, Actions: []contracts.DownloadAction{}}
	source, err := finiteCLIRegular(root, name)
	if err == nil {
		if err = downloadPrivateFile(source); err == nil {
			err = contracts.Decode(source, &file)
		}
		closeErr := source.Close()
		if err = errors.Join(err, closeErr); err != nil {
			return err
		}
		if err = file.Validate(); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err = action.Validate(); err != nil {
		return err
	}
	for _, existing := range file.Actions {
		if existing.ID == action.ID {
			same := existing
			same.HumanState = action.HumanState
			if !bytesEqualDownloadAction(same, action) {
				return errors.New("download action identity or destination is already bound")
			}
			return nil
		}
	}
	file.Actions = append(file.Actions, action)
	body, err := json.Marshal(file)
	if err != nil {
		return err
	}
	if len(body) > contracts.MaxMetadataBytes {
		return errors.New("download action file is full; archive completed entries before adding requests")
	}
	return finiteCLIWrite(root, name, body, true)
}
func bytesEqualDownloadAction(a, b contracts.DownloadAction) bool {
	first, _ := contracts.Digest(a)
	second, _ := contracts.Digest(b)
	return first == second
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
func runDownloadCommand(ctx context.Context, client *agent.Client, args []string, out io.Writer) (bool, error) {
	if len(args) == 0 || args[0] != "request-download" {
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
