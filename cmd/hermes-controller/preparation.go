package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
	"hermes/internal/controller"
)

// These local administrative commands are dispatched before normal service
// configuration/TLS processing. They never start a controller service.
func runPreparationCommand(ctx context.Context, args []string, out io.Writer) (bool, error) {
	if len(args) == 0 {
		return false, nil
	}
	name := args[0]
	if name != "preparation-inspect" && name != "preparation-cancel-upload" && name != "preparation-retire" {
		return false, nil
	}
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	root := flags.String("root", "", "absolute stopped controller state root")
	owner := flags.String("owner", "", "inspect one exact original managed owner")
	after := flags.String("after", "", "opaque next_after cursor from the previous inventory page")
	if err := flags.Parse(args[1:]); err != nil {
		return true, err
	}
	if !filepath.IsAbs(*root) {
		return true, errors.New("absolute --root required")
	}
	var result any
	var operationErr error
	if name == "preparation-inspect" {
		if flags.NArg() != 0 || *owner != "" && *after != "" {
			return true, errors.New("preparation-inspect requires --root and optional --owner OR --after")
		}
		inventory, err := controller.InspectPreparations(ctx, *root, *owner, *after)
		if err != nil {
			return true, err
		}
		result = inventory
	} else {
		if flags.NArg() != 1 || *owner != "" || *after != "" {
			return true, fmt.Errorf("%s requires --root ROOT REQUEST.json", name)
		}
		if name == "preparation-cancel-upload" {
			var request contracts.PreparationCancelRequest
			if err := readPreparationRequest(flags.Arg(0), &request); err != nil {
				return true, err
			}
			if err := request.Validate(); err != nil {
				return true, err
			}
			receipt, err := controller.CancelPreparationUpload(ctx, *root, request)
			if receipt.SchemaVersion == 0 {
				return true, err
			}
			result, operationErr = receipt, err
		} else {
			var request contracts.PreparationRetireRequest
			if err := readPreparationRequest(flags.Arg(0), &request); err != nil {
				return true, err
			}
			if err := request.Validate(); err != nil {
				return true, err
			}
			receipt, err := controller.RetirePreparation(ctx, *root, request)
			if receipt.SchemaVersion == 0 {
				return true, err
			}
			result, operationErr = receipt, err
		}
	}
	data, err := json.Marshal(result)
	if err != nil || len(data)+1 > contracts.MaxMetadataBytes {
		return true, errors.Join(operationErr, errors.New("preparation recovery response exceeds metadata bound"))
	}
	data = append(data, '\n')
	n, err := out.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	return true, errors.Join(operationErr, err)
}

func readPreparationRequest(path string, dst any) (resultErr error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return errors.New("preparation request directory unavailable")
	}
	defer func() { resultErr = errors.Join(resultErr, root.Close()) }()
	file, err := root.OpenFile(filepath.Base(path), os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return errors.New("preparation request file unavailable")
	}
	defer func() { resultErr = errors.Join(resultErr, file.Close()) }()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > contracts.MaxMetadataBytes {
		return errors.New("preparation request must be a bounded regular file")
	}
	body, err := io.ReadAll(io.LimitReader(file, contracts.MaxMetadataBytes+1))
	if err != nil || len(body) > contracts.MaxMetadataBytes {
		return errors.New("preparation request read failed or exceeded bound")
	}
	if err := contracts.Decode(bytes.NewReader(body), dst); err != nil {
		return errors.New("invalid preparation request JSON")
	}
	return nil
}
