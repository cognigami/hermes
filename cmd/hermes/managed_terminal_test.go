package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
	"hermes/internal/controllerclient"
)

func TestManagedTerminalCLIOptInAndOriginalIdentity(t *testing.T) {
	id := "owner?slot=one&value#fragment%+ space"
	observed := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	want := controller.ManagedTerminalStatus{SchemaVersion: contracts.Version, OwnerID: id, Execution: &kaggle.Ref{Owner: "owner", Slug: "exact-private", Version: 7, Private: true}, ExecutionTerminal: true, StatusKnown: true, Status: kaggle.TerminalError, ObservedAt: &observed}
	calls := 0
	client := workflowCLIClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || r.URL.EscapedPath() != "/v1/managed-sessions/"+url.PathEscape(id)+"/terminal-status" || r.URL.RawQuery != "" || r.ContentLength != 0 {
			t.Error("terminal view did not use one exact metadata-only owner path")
		}
		json.NewEncoder(w).Encode(want)
	})
	var out bytes.Buffer
	handled, err := runManagedCommand(context.Background(), client, []string{"managed-terminal-status", id}, &out)
	var got controller.ManagedTerminalStatus
	if !handled || err != nil || contracts.Decode(&out, &got) != nil || got.Validate(id) != nil || calls != 1 {
		t.Fatal("terminal metadata command failed", handled, err)
	}
	if got.Status != kaggle.TerminalError || got.Execution == nil || *got.Execution != *want.Execution || got.ObservedAt == nil || !got.ObservedAt.Equal(observed) {
		t.Fatal("terminal command invented or lost original status evidence")
	}
}

func TestManagedTerminalCLIRejectsInvalidStatusBeforeOutput(t *testing.T) {
	for _, body := range []string{
		`{}`,
		`{"schema_version":1,"owner_id":"other","execution_terminal":false,"status_known":false}`,
		`{"schema_version":1,"owner_id":"owner","execution_terminal":true,"status_known":true,"status":"ERROR"}`,
		`{"schema_version":1,"owner_id":"owner","execution_terminal":false,"status_known":false,"private":"PRIVATE-CAPABILITY"}`,
	} {
		client := workflowCLIClient(t, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(body)) })
		var out bytes.Buffer
		if _, err := runManagedCommand(context.Background(), client, []string{"managed-terminal-status", "owner"}, &out); !errors.Is(err, controllerclient.ErrProtocol) || out.Len() != 0 {
			t.Fatal("invalid terminal response was printed or accepted", err)
		}
	}
	for _, args := range [][]string{{"managed-terminal-status"}, {"managed-terminal-status", "one", "two"}, {"managed-terminal-status", "nested/owner"}} {
		if handled, err := runManagedCommand(context.Background(), nil, args, new(bytes.Buffer)); !handled || err == nil {
			t.Fatal("invalid terminal command reached transport", handled, err)
		}
	}
}
