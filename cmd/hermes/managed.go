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
	if len(args) == 0 || args[0] != "managed-status" {
		return false, nil
	}
	if len(args) != 2 || args[1] == "" || len(args[1]) > 256 || strings.ContainsAny(args[1], "/\x00\r\n") {
		return true, fmt.Errorf("managed-status requires one bounded managed session ID path segment")
	}
	id := args[1]
	var status controller.ManagedSession
	if err := client.Do(ctx, http.MethodGet, "/v1/managed-sessions/"+url.PathEscape(id), nil, &status); err != nil {
		return true, err
	}
	if status.ID != id {
		return true, fmt.Errorf("%w: incompatible managed session identity", agent.ErrProtocol)
	}
	return true, json.NewEncoder(out).Encode(status)
}
