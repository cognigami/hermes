package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"hermes/internal/agent"
	"hermes/internal/controller"
)

func runManagedCommand(ctx context.Context, client *agent.Client, args []string, out io.Writer) (bool, error) {
	if len(args) == 0 || args[0] != "managed-status" && args[0] != "managed-terminal-status" && args[0] != "managed-failure-status" && args[0] != "managed-memory-status" {
		return false, nil
	}
	if len(args) != 2 || args[1] == "" || len(args[1]) > 256 || strings.ContainsAny(args[1], "/\x00\r\n") {
		return true, fmt.Errorf("%s requires one bounded managed session ID path segment", args[0])
	}
	id := args[1]
	if args[0] == "managed-memory-status" {
		var status controller.ManagedMemoryStatus
		if err := client.Do(ctx, http.MethodGet, "/v1/managed-sessions/"+url.PathEscape(id)+"/memory-status", nil, &status); err != nil {
			return true, err
		}
		if status.Validate(id) != nil {
			return true, fmt.Errorf("%w: incompatible managed memory identity", agent.ErrProtocol)
		}
		return true, json.NewEncoder(out).Encode(status)
	}
	if args[0] == "managed-failure-status" {
		var status controller.ManagedFailureStatus
		if err := client.Do(ctx, http.MethodGet, "/v1/managed-sessions/"+url.PathEscape(id)+"/failure-status", nil, &status); err != nil {
			return true, err
		}
		if status.Validate(id) != nil {
			return true, fmt.Errorf("%w: incompatible managed failure identity", agent.ErrProtocol)
		}
		return true, json.NewEncoder(out).Encode(status)
	}
	if args[0] == "managed-terminal-status" {
		var status controller.ManagedTerminalStatus
		if err := client.Do(ctx, http.MethodGet, "/v1/managed-sessions/"+url.PathEscape(id)+"/terminal-status", nil, &status); err != nil {
			return true, err
		}
		if status.Validate(id) != nil {
			return true, fmt.Errorf("%w: incompatible managed terminal identity", agent.ErrProtocol)
		}
		return true, json.NewEncoder(out).Encode(status)
	}
	var status controller.ManagedSession
	if err := client.Do(ctx, http.MethodGet, "/v1/managed-sessions/"+url.PathEscape(id), nil, &status); err != nil {
		return true, err
	}
	if status.ID != id {
		return true, fmt.Errorf("%w: incompatible managed session identity", agent.ErrProtocol)
	}
	return true, json.NewEncoder(out).Encode(status)
}
