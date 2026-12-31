package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
)

func TestPerryUnitCLIStatusEscapesIdentityAndUsesNormalRoutes(t *testing.T) {
	calls := 0
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || r.URL.Path != "/v1/unit-status" || r.URL.Query().Get("run") != "run&other=value" || r.URL.Query().Get("unit") != "unit?other=value" {
			t.Error("unit status selected a different resource")
		}
		json.NewEncoder(w).Encode(contracts.UnitStatus{SchemaVersion: 1, RunID: r.URL.Query().Get("run"), UnitID: r.URL.Query().Get("unit")})
	}))
	defer server.Close()
	client := &controllerclient.Client{URL: server.URL, HTTP: server.Client()}
	var out bytes.Buffer
	handled, err := runUnitOpsCommand(context.Background(), client, []string{"unit-status", "run&other=value", "unit?other=value"}, &out)
	if !handled || err != nil || calls != 1 || !strings.Contains(out.String(), `"schema_version":1`) {
		t.Fatal("normal unit status CLI failed", err)
	}
}
func TestPerryUnitCLIMutationsPreserveExactRequests(t *testing.T) {
	for _, mode := range []string{"unit-repair", "validation-retry", "terminal-finite-overlap", "terminal-finite-renewal"} {
		t.Run(mode, func(t *testing.T) {
			command := mode
			if mode == "terminal-finite-overlap" || mode == "terminal-finite-renewal" {
				command = "unit-repair"
			}
			status := contracts.UnitStatus{SchemaVersion: 1, RunID: "run", UnitID: "unit", SpecDigest: contracts.Hash([]byte("unit")), InspectionToken: contracts.Hash([]byte("inspection"))}
			repair := contracts.UnitRepairRequest{SchemaVersion: 1, RequestID: "same-request", RunID: status.RunID, UnitID: status.UnitID, SpecDigest: status.SpecDigest, ExpectedInspectionToken: status.InspectionToken, GrantAttempts: 1, Reason: "operator bounded retry"}
			if mode == "terminal-finite-overlap" || mode == "terminal-finite-renewal" {
				repair.GrantAttempts = 0
				repair.TerminalFiniteOverlap = &contracts.TerminalFiniteOverlapApproval{AcceptDuplicateExecution: true, Owners: []contracts.TerminalFiniteOverlapOwner{{AssignmentID: "original-finite", AssignmentDigest: contracts.Hash([]byte("original-assignment"))}}}
			}
			if mode == "terminal-finite-renewal" {
				repair.TerminalFiniteOverlap.Renewal = &contracts.TerminalFiniteOverlapRenewal{PredecessorRequestID: "prior-consent", ConsumedAssignmentID: "retired-assignment", RetiredOwnerID: "retired-owner"}
			}
			var request any = repair
			if command == "validation-retry" {
				request = contracts.ValidationRetryRequest{SchemaVersion: 1, RequestID: repair.RequestID, RunID: repair.RunID, UnitID: repair.UnitID, SpecDigest: repair.SpecDigest, ExpectedInspectionToken: repair.ExpectedInspectionToken, CandidateDigest: contracts.Hash([]byte("candidate")), GrantAttempts: 1, Reason: repair.Reason}
			}
			body, _ := json.Marshal(request)
			file := filepath.Join(t.TempDir(), "request.json")
			if err := os.WriteFile(file, body, 0600); err != nil {
				t.Fatal(err)
			}
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.URL.Path != "/v1/"+command {
					t.Error("wrong unit mutation route")
				}
				var got json.RawMessage
				if err := contracts.Decode(r.Body, &got); err != nil {
					t.Error("request failed strict wire decoding")
				}
				var wantValue, gotValue any
				json.Unmarshal(body, &wantValue)
				json.Unmarshal(got, &gotValue)
				want, _ := json.Marshal(wantValue)
				actual, _ := json.Marshal(gotValue)
				if !bytes.Equal(want, actual) {
					t.Error("CLI altered operator identity/precondition/grant")
				}
				json.NewEncoder(w).Encode(status)
			}))
			defer server.Close()
			client := &controllerclient.Client{URL: server.URL, HTTP: server.Client()}
			var out bytes.Buffer
			handled, err := runUnitOpsCommand(context.Background(), client, []string{command, file}, &out)
			if !handled || err != nil {
				t.Fatal("unit mutation CLI failed", err)
			}
		})
	}
}
func TestPerryUnitCLIRejectsMalformedOrNonregularRequestsBeforeNetwork(t *testing.T) {
	root := t.TempDir()
	regular := filepath.Join(root, "request.json")
	if err := os.WriteFile(regular, []byte(`{"unknown":true}`), 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(regular, link); err != nil {
		t.Fatal(err)
	}
	fifo := filepath.Join(root, "fifo")
	if err := unix.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{regular, link, fifo, root} {
		for _, command := range []string{"unit-repair", "validation-retry"} {
			handled, err := runUnitOpsCommand(context.Background(), nil, []string{command, path}, new(bytes.Buffer))
			if !handled || err == nil {
				t.Fatal("invalid unit request reached transport")
			}
		}
	}
	for _, args := range [][]string{{"unit-status", "run"}, {"unit-repair"}, {"validation-retry"}, {"resource-status"}, {"resource-policy", "one", "two"}} {
		handled, err := runUnitOpsCommand(context.Background(), nil, args, new(bytes.Buffer))
		if !handled || err == nil {
			t.Fatal("invalid command arity reached transport")
		}
	}
}
