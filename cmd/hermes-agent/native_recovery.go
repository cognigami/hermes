package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	"hermes/internal/agent"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
)

// A separate command intentionally has no runtime, poll, registration or resume
// flags. It can deliver retained originals, never launch application execution.
func runNativeRecoveryCommand(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("recover-terminated", flag.ContinueOnError)
	root := flags.String("root", "", "absolute existing stopped agent state root")
	url := flags.String("url", "https://localhost:8443", "existing controller URL")
	ca := flags.String("ca", "", "server CA")
	cert := flags.String("cert", "", "original worker certificate")
	key := flags.String("key", "", "original worker key")
	maximum := flags.Int64("max-artifact-bytes", 1<<20, "original approved artifact-size limit")
	timeout := flags.Duration("timeout", time.Minute, "administrative delivery timeout, not renewed execution rights")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 1 || !filepath.IsAbs(*root) || *maximum <= 0 || *maximum == 1<<63-1 || *timeout <= 0 {
		return errors.New("recover-terminated requires absolute --root, positive limits and one confirmation JSON file")
	}
	request, err := readNativeRecoveryRequest(flags.Arg(0))
	if err != nil {
		return err
	}
	if err := request.Validate(); err != nil {
		return err
	}
	client, err := controllerclient.NewClient(*url, *ca, *cert, *key)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	result, operationErr := agent.RecoverTerminated(ctx, agent.NativeRecoveryConfig{Root: *root, Client: client, MaxArtifactBytes: *maximum}, request)
	if result.SchemaVersion == 0 {
		if operationErr == nil {
			return errors.New("native recovery returned no valid receipt")
		}
		return operationErr
	}
	return errors.Join(operationErr, json.NewEncoder(out).Encode(result))
}

func readNativeRecoveryRequest(path string) (result contracts.NativeTerminationConfirmation, resultErr error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return result, errors.New("native recovery request directory unavailable")
	}
	defer func() { resultErr = errors.Join(resultErr, root.Close()) }()
	file, err := root.OpenFile(filepath.Base(path), os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return result, errors.New("native recovery request file unavailable")
	}
	defer func() { resultErr = errors.Join(resultErr, file.Close()) }()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > contracts.MaxMetadataBytes {
		return result, errors.New("native recovery request must be a bounded regular file")
	}
	body, err := io.ReadAll(io.LimitReader(file, contracts.MaxMetadataBytes+1))
	if err != nil || len(body) > contracts.MaxMetadataBytes {
		return result, errors.New("native recovery request read failed or exceeded bound")
	}
	if err := contracts.Decode(bytes.NewReader(body), &result); err != nil {
		return result, errors.New("invalid native recovery request JSON")
	}
	return result, nil
}
