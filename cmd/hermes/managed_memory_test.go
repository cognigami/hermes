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

	"hermes/internal/contracts"
	"hermes/internal/controller"
	"hermes/internal/controllerclient"
)

func TestManagedMemoryCLIExactReadOnlyAndSafe(t *testing.T) {
	id := "original?owner#fragment% space"
	want := controller.ManagedMemoryStatus{SchemaVersion: 1, Terminal: controller.ManagedTerminalStatus{SchemaVersion: 1, OwnerID: id}, Status: "not_prepared"}
	calls := 0
	client := workflowCLIClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || r.URL.EscapedPath() != "/v1/managed-sessions/"+url.PathEscape(id)+"/memory-status" || r.URL.RawQuery != "" || r.ContentLength != 0 {
			t.Error("memory view changed original identity or mutated")
		}
		json.NewEncoder(w).Encode(want)
	})
	var out bytes.Buffer
	handled, err := runManagedCommand(context.Background(), client, []string{"managed-memory-status", id}, &out)
	var got controller.ManagedMemoryStatus
	if !handled || err != nil || contracts.Decode(&out, &got) != nil || got.Validate(id) != nil || calls != 1 || got.Status != want.Status {
		t.Fatal("cached memory command failed", handled, err)
	}
}

func TestManagedMemoryCLIRejectsUntrustedDiagnosticStrings(t *testing.T) {
	for _, body := range []string{
		`{}`,
		`{"schema_version":1,"terminal":{"schema_version":1,"owner_id":"owner","execution_terminal":false,"status_known":false},"status":"https://synthetic.invalid/PRIVATE-CAPABILITY"}`,
		`{"schema_version":1,"terminal":{"schema_version":1,"owner_id":"owner","execution_terminal":false,"status_known":false},"status":"recorded","document":{"schema_version":1,"raw_proc":"PRIVATE-CAPABILITY"}}`,
	} {
		client := workflowCLIClient(t, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(body)) })
		var out bytes.Buffer
		_, err := runManagedCommand(context.Background(), client, []string{"managed-memory-status", "owner"}, &out)
		if err == nil || out.Len() != 0 || strings.Contains(err.Error(), "PRIVATE-CAPABILITY") {
			t.Fatal("unvalidated diagnostic escaped protocol boundary", err)
		}
		if body == `{}` && !errors.Is(err, controllerclient.ErrProtocol) {
			t.Fatal("invalid memory identity lost protocol classification", err)
		}
	}
}
