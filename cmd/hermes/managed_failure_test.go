package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controller/kaggle"
	"hermes/internal/controllerclient"
)

func TestManagedFailureCLIExactAndSafe(t *testing.T) {
	id := "original?owner#fragment% space"
	observed := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	want := controller.ManagedFailureStatus{SchemaVersion: contracts.Version, Terminal: controller.ManagedTerminalStatus{SchemaVersion: contracts.Version, OwnerID: id, Execution: &kaggle.Ref{Owner: "owner", Slug: "original", Version: 7, Private: true}, ExecutionTerminal: true, StatusKnown: true, Status: kaggle.TerminalError, ObservedAt: &observed}, ReasonRecorded: true, Reason: kaggle.NotebookFailureReportedMemory, Summary: kaggle.NotebookFailureReportedMemory.Summary()}
	calls := 0
	client := workflowCLIClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || r.URL.EscapedPath() != "/v1/managed-sessions/"+url.PathEscape(id)+"/failure-status" || r.URL.RawQuery != "" || r.ContentLength != 0 {
			t.Error("failure view changed original owner identity or sent mutation")
		}
		json.NewEncoder(w).Encode(want)
	})
	var out bytes.Buffer
	handled, err := runManagedCommand(context.Background(), client, []string{"managed-failure-status", id}, &out)
	var got controller.ManagedFailureStatus
	if !handled || err != nil || contracts.Decode(&out, &got) != nil || got.Validate(id) != nil || calls != 1 || got.Summary != want.Summary {
		t.Fatal("safe failure command failed", handled, err)
	}
}

func TestManagedFailureCLIRejectsArbitraryReasonOrSummary(t *testing.T) {
	for _, body := range []string{
		`{}`,
		`{"schema_version":1,"terminal":{"schema_version":1,"owner_id":"owner","execution_terminal":false,"status_known":false},"reason_recorded":false,"summary":"https://synthetic.invalid/PRIVATE-CAPABILITY"}`,
		`{"schema_version":1,"terminal":{"schema_version":1,"owner_id":"owner","execution_terminal":false,"status_known":false},"reason_recorded":true,"reason":"PRIVATE-CAPABILITY","summary":"unknown"}`,
	} {
		client := workflowCLIClient(t, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(body)) })
		var out bytes.Buffer
		if _, err := runManagedCommand(context.Background(), client, []string{"managed-failure-status", "owner"}, &out); !errors.Is(err, controllerclient.ErrProtocol) || out.Len() != 0 || strings.Contains(err.Error(), "PRIVATE-CAPABILITY") {
			t.Fatal("failure command printed untrusted reason or leaked protocol detail", err)
		}
	}
	for _, args := range [][]string{{"managed-failure-status"}, {"managed-failure-status", "one", "two"}, {"managed-failure-status", "nested/id"}} {
		if handled, err := runManagedCommand(context.Background(), nil, args, new(bytes.Buffer)); !handled || err == nil {
			t.Fatal("invalid failure command reached IO", handled, err)
		}
	}
}
