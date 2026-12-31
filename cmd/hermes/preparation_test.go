package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
)

func TestPreparationCLIUsesExactNormalRoutesAndPreservesFences(t *testing.T) {
	for _, command := range []string{"managed-preparation-status", "managed-preparation-control", "managed-preparation-handoff", "preparation-inspect", "preparation-retire"} {
		t.Run(command, func(t *testing.T) {
			closed := true
			status := contracts.ManagedPreparationStatus{SchemaVersion: 1, Generation: "current-generation", Revision: 4, Closed: true, Drained: true, Scope: "all_managed_advancement_and_fresh_cpu_seals"}
			control := contracts.ManagedPreparationControl{SchemaVersion: 1, RequestID: "control", Generation: status.Generation, ExpectedRevision: 3, Closed: &closed}
			revision := status.Revision
			retire := contracts.PreparationRetireRequest{SchemaVersion: 1, RequestID: "retire", OwnerID: "exact-owner", ExpectedInspectionToken: contracts.Hash([]byte("snapshot")), Reason: "explicit scoped no-submit retirement", ManagedGeneration: status.Generation, ManagedRevision: &revision}
			calls := 0
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				switch command {
				case "managed-preparation-status":
					if r.Method != "GET" || r.URL.Path != "/v1/managed-preparation" {
						t.Error("wrong status route")
					}
					json.NewEncoder(w).Encode(status)
				case "managed-preparation-control", "managed-preparation-handoff":
					var got contracts.ManagedPreparationControl
					if r.Method != "POST" || r.URL.Path != "/v1/managed-preparation" || contracts.Decode(r.Body, &got) != nil || got.Generation != control.Generation || got.ExpectedRevision != control.ExpectedRevision || got.Closed == nil || !*got.Closed {
						t.Error("control fence changed")
					}
					json.NewEncoder(w).Encode(status)
				case "preparation-inspect":
					if r.Method != "GET" || r.URL.Path != "/v1/preparations/exact-owner" {
						t.Error("wrong exact-owner route")
					}
					json.NewEncoder(w).Encode(contracts.PreparationInspection{SchemaVersion: 1, Admission: status, Owner: contracts.PreparationOwner{OwnerID: "exact-owner"}})
				case "preparation-retire":
					var got contracts.PreparationRetireRequest
					decodeErr := contracts.Decode(r.Body, &got)
					want, _ := json.Marshal(retire)
					actual, _ := json.Marshal(got)
					if r.Method != "POST" || r.URL.Path != "/v1/preparation-retire" || decodeErr != nil || !bytes.Equal(want, actual) {
						t.Error("retirement fence changed")
					}
					json.NewEncoder(w).Encode(contracts.PreparationRetireResult{SchemaVersion: 1, RequestID: retire.RequestID, OwnerID: retire.OwnerID})
				}
			}))
			defer server.Close()
			args := []string{command}
			if command == "preparation-inspect" {
				args = append(args, "exact-owner")
			}
			if command == "managed-preparation-control" || command == "managed-preparation-handoff" || command == "preparation-retire" {
				var value any = control
				if command == "preparation-retire" {
					value = retire
				}
				body, _ := json.Marshal(value)
				file := filepath.Join(t.TempDir(), "request.json")
				if err := os.WriteFile(file, body, 0600); err != nil {
					t.Fatal(err)
				}
				args = append(args, file)
			}
			var out bytes.Buffer
			handled, err := runPreparationOpsCommand(context.Background(), &controllerclient.Client{URL: server.URL, HTTP: server.Client()}, args, &out)
			if !handled || err != nil || calls != 1 {
				t.Fatal("normal CLI failed", handled, calls, err)
			}
		})
	}
}
func TestPreparationCLIMalformedClosedNeverReachesNetwork(t *testing.T) {
	for _, field := range []string{"", `,"closed":null`, `,"closed":false,"closed":true`, `,"closed":0`} {
		body := []byte(`{"schema_version":1,"request_id":"control","generation":"generation","expected_revision":0` + field + `}`)
		file := filepath.Join(t.TempDir(), "request.json")
		if err := os.WriteFile(file, body, 0600); err != nil {
			t.Fatal(err)
		}
		for _, command := range []string{"managed-preparation-control", "managed-preparation-handoff"} {
			if handled, err := runPreparationOpsCommand(context.Background(), nil, []string{command, file}, new(bytes.Buffer)); !handled || err == nil {
				t.Fatal("ambiguous control reached network", command)
			}
		}
	}
}
