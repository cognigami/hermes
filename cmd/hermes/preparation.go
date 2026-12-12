package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"

	"hermes/internal/agent"
	"hermes/internal/contracts"
)

func runPreparationOpsCommand(ctx context.Context, client *agent.Client, args []string, out io.Writer) (bool, error) {
	if len(args) == 0 {
		return false, nil
	}
	switch args[0] {
	case "managed-preparation-status":
		if len(args) != 1 {
			return true, fmt.Errorf("managed-preparation-status takes no arguments")
		}
		var result contracts.ManagedPreparationStatus
		if err := client.Do(ctx, "GET", "/v1/managed-preparation", nil, &result); err != nil {
			return true, err
		}
		if err := result.Validate(); err != nil {
			return true, err
		}
		return true, json.NewEncoder(out).Encode(result)
	case "managed-preparation-control":
		if len(args) != 2 {
			return true, fmt.Errorf("managed-preparation-control requires REQUEST.json")
		}
		var request contracts.ManagedPreparationControl
		if err := readUnitOpsRequest(args[1], &request); err != nil {
			return true, err
		}
		if err := request.Validate(); err != nil {
			return true, err
		}
		var result contracts.ManagedPreparationStatus
		if err := client.Do(ctx, "POST", "/v1/managed-preparation", request, &result); err != nil {
			return true, err
		}
		if err := result.Validate(); err != nil {
			return true, err
		}
		if result.Generation != request.Generation || result.Revision != request.ExpectedRevision+1 || result.Closed != *request.Closed {
			return true, fmt.Errorf("managed preparation control reply differs from request")
		}
		return true, json.NewEncoder(out).Encode(result)
	case "preparation-inspect":
		if len(args) != 2 {
			return true, fmt.Errorf("preparation-inspect requires EXACT_OWNER_ID")
		}
		var result contracts.PreparationInspection
		if err := client.Do(ctx, "GET", "/v1/preparations/"+url.PathEscape(args[1]), nil, &result); err != nil {
			return true, err
		}
		if result.SchemaVersion != 1 || result.Owner.OwnerID != args[1] {
			return true, fmt.Errorf("preparation inspection reply differs from owner")
		}
		if err := result.Admission.Validate(); err != nil {
			return true, err
		}
		return true, json.NewEncoder(out).Encode(result)
	case "preparation-retire":
		if len(args) != 2 {
			return true, fmt.Errorf("preparation-retire requires REQUEST.json")
		}
		var request contracts.PreparationRetireRequest
		if err := readUnitOpsRequest(args[1], &request); err != nil {
			return true, err
		}
		if err := request.Validate(); err != nil {
			return true, err
		}
		if request.ManagedGeneration == "" || request.ManagedRevision == nil {
			return true, fmt.Errorf("live preparation retirement requires generation/revision fence")
		}
		var result contracts.PreparationRetireResult
		if err := client.Do(ctx, "POST", "/v1/preparation-retire", request, &result); err != nil {
			return true, err
		}
		if result.SchemaVersion != 1 || result.RequestID != request.RequestID || result.OwnerID != request.OwnerID {
			return true, fmt.Errorf("preparation retirement reply differs from request")
		}
		return true, json.NewEncoder(out).Encode(result)
	}
	return false, nil
}
