package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controllerclient"
)

func readUnitOpsRequest(path string, dst any) error {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer root.Close()
	return finiteCLIMetadata(root, filepath.Base(path), dst)
}
func runUnitOpsCommand(ctx context.Context, client *controllerclient.Client, args []string, out io.Writer) (bool, error) {
	if len(args) == 0 {
		return false, nil
	}
	switch args[0] {
	case "unit-status":
		if len(args) != 3 {
			return true, fmt.Errorf("unit-status requires RUN UNIT")
		}
		var result contracts.UnitStatus
		if err := client.Do(ctx, "GET", "/v1/unit-status?run="+url.QueryEscape(args[1])+"&unit="+url.QueryEscape(args[2]), nil, &result); err != nil {
			return true, err
		}
		return true, json.NewEncoder(out).Encode(result)
	case "unit-repair":
		if len(args) != 2 {
			return true, fmt.Errorf("unit-repair requires REQUEST.json")
		}
		var request contracts.UnitRepairRequest
		if err := readUnitOpsRequest(args[1], &request); err != nil {
			return true, err
		}
		if err := request.Validate(); err != nil {
			return true, err
		}
		var result contracts.UnitStatus
		if err := client.Do(ctx, "POST", "/v1/unit-repair", request, &result); err != nil {
			return true, err
		}
		return true, json.NewEncoder(out).Encode(result)
	case "validation-retry":
		if len(args) != 2 {
			return true, fmt.Errorf("validation-retry requires REQUEST.json")
		}
		var request contracts.ValidationRetryRequest
		if err := readUnitOpsRequest(args[1], &request); err != nil {
			return true, err
		}
		if err := request.Validate(); err != nil {
			return true, err
		}
		var result contracts.UnitStatus
		if err := client.Do(ctx, "POST", "/v1/validation-retry", request, &result); err != nil {
			return true, err
		}
		return true, json.NewEncoder(out).Encode(result)
	case "resource-status":
		if len(args) != 2 {
			return true, fmt.Errorf("resource-status requires HOST")
		}
		var result controller.ResourceHostStatus
		if err := client.Do(ctx, "GET", "/v1/resources?host="+url.QueryEscape(args[1]), nil, &result); err != nil {
			return true, err
		}
		return true, json.NewEncoder(out).Encode(result)
	case "resource-policy":
		if len(args) == 1 {
			var result contracts.ResourcePolicy
			if err := client.Do(ctx, "GET", "/v1/resource-policy", nil, &result); err != nil {
				return true, err
			}
			return true, json.NewEncoder(out).Encode(result)
		}
		if len(args) != 2 {
			return true, fmt.Errorf("resource-policy accepts an optional REQUEST.json")
		}
		var request contracts.PolicyRequest
		if err := readUnitOpsRequest(args[1], &request); err != nil {
			return true, err
		}
		var result contracts.Acknowledgment
		if err := client.Do(ctx, "POST", "/v1/resource-policy", request, &result); err != nil {
			return true, err
		}
		return true, json.NewEncoder(out).Encode(result)
	}
	return false, nil
}
