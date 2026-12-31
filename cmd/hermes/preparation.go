package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
)

func runPreparationOpsCommand(ctx context.Context, client *controllerclient.Client, args []string, out io.Writer) (bool, error) {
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
	case "managed-preparation-control", "managed-preparation-handoff":
		if len(args) != 2 {
			return true, fmt.Errorf("%s requires REQUEST.json", args[0])
		}
		var request contracts.ManagedPreparationControl
		if err := readUnitOpsRequest(args[1], &request); err != nil {
			return true, err
		}
		if err := request.Validate(); err != nil {
			return true, err
		}
		if args[0] == "managed-preparation-handoff" && !*request.Closed {
			return true, fmt.Errorf("managed-preparation-handoff requires closed:true")
		}
		result, err := sendManagedPreparationControl(ctx, client, request)
		if err != nil {
			return true, err
		}
		if args[0] == "managed-preparation-handoff" && !result.Drained {
			fmt.Fprintf(os.Stderr, "Admission closed; waiting for %d admitted managed operations to drain. Interrupting does not resume admission.\n", result.ActiveOperations)
			if _, err = waitManagedPreparationDrain(ctx, client, result); err != nil {
				return true, err
			}
			// Raw status is process-local. Reconfirm the original close against
			// durable intent, including a newer resume with a lost commit ACK.
			result, err = sendManagedPreparationControl(ctx, client, request)
			if err != nil {
				return true, err
			}
			if !result.Drained {
				return true, fmt.Errorf("managed handoff drain not confirmed")
			}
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

func sendManagedPreparationControl(ctx context.Context, client *controllerclient.Client, request contracts.ManagedPreparationControl) (contracts.ManagedPreparationStatus, error) {
	var result contracts.ManagedPreparationStatus
	if err := client.Do(ctx, "POST", "/v1/managed-preparation", request, &result); err != nil {
		return result, err
	}
	if err := result.Validate(); err != nil {
		return result, err
	}
	if result.Generation != request.Generation || result.Revision != request.ExpectedRevision+1 || result.Closed != *request.Closed {
		return result, fmt.Errorf("managed preparation control reply differs from request")
	}
	return result, nil
}

// Polling observes the original close; it never cancels owned work, changes the
// fence, or resumes admission. There is deliberately no handoff expiry.
func waitManagedPreparationDrain(ctx context.Context, client *controllerclient.Client, closed contracts.ManagedPreparationStatus) (contracts.ManagedPreparationStatus, error) {
	if closed.Drained {
		return closed, nil
	}
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return contracts.ManagedPreparationStatus{}, fmt.Errorf("managed handoff not verified; admission not reopened: %w", ctx.Err())
		case <-ticker.C:
		}
		var current contracts.ManagedPreparationStatus
		if err := client.Do(ctx, "GET", "/v1/managed-preparation", nil, &current); err != nil {
			return contracts.ManagedPreparationStatus{}, fmt.Errorf("managed handoff not verified; admission not reopened: %w", err)
		}
		if err := current.Validate(); err != nil {
			return contracts.ManagedPreparationStatus{}, err
		}
		if current.Generation != closed.Generation || current.Revision != closed.Revision || !current.Closed {
			return contracts.ManagedPreparationStatus{}, fmt.Errorf("managed handoff admission fence changed; no handoff verified")
		}
		if current.Drained {
			return current, nil
		}
	}
}
