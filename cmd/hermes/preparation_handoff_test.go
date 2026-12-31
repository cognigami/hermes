package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
)

func handoffRequestFile(t *testing.T, closed bool) (string, contracts.ManagedPreparationControl) {
	t.Helper()
	r := contracts.ManagedPreparationControl{SchemaVersion: 1, RequestID: "planned-handoff", Generation: "original-generation", ExpectedRevision: 3, Closed: &closed}
	body, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "handoff.json")
	if err = os.WriteFile(file, body, 0600); err != nil {
		t.Fatal(err)
	}
	return file, r
}

func handoffStatus(active int) contracts.ManagedPreparationStatus {
	return contracts.ManagedPreparationStatus{SchemaVersion: 1, Generation: "original-generation", Revision: 4, Closed: true, ActiveOperations: active, Drained: active == 0, Scope: "all_managed_advancement_and_fresh_cpu_seals"}
}

func TestManagedHandoffCLIWaitsForExactDrain(t *testing.T) {
	file, request := handoffRequestFile(t, true)
	var posts, gets atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/managed-preparation" {
			t.Error("handoff attempted another route")
		}
		switch r.Method {
		case "POST":
			n := posts.Add(1)
			var got contracts.ManagedPreparationControl
			if err := contracts.Decode(r.Body, &got); err != nil {
				t.Error(err)
			}
			want, _ := json.Marshal(request)
			actual, _ := json.Marshal(got)
			if !bytes.Equal(want, actual) {
				t.Error("handoff changed the original nonce/body/fence")
			}
			if n == 1 {
				json.NewEncoder(w).Encode(handoffStatus(2))
			} else {
				json.NewEncoder(w).Encode(handoffStatus(0))
			}
		case "GET":
			n := gets.Add(1)
			json.NewEncoder(w).Encode(handoffStatus(2 - int(n)))
		default:
			t.Error("handoff attempted a non-control/observation effect")
		}
	}))
	defer server.Close()
	var out bytes.Buffer
	handled, err := runPreparationOpsCommand(context.Background(), &controllerclient.Client{URL: server.URL, HTTP: server.Client()}, []string{"managed-preparation-handoff", file}, &out)
	if !handled || err != nil || posts.Load() != 2 || gets.Load() != 2 {
		t.Fatal("handoff did not close, observe drain, and reconfirm the exact original close", handled, err, posts.Load(), gets.Load())
	}
	var result contracts.ManagedPreparationStatus
	if err = contracts.Decode(&out, &result); err != nil || result != handoffStatus(0) {
		t.Fatal("handoff did not produce only the final verified drain", result, err)
	}
}

func TestManagedHandoffCLIRefusesChangedFenceOrUncertainObservation(t *testing.T) {
	for _, kind := range []string{"generation", "revision", "reopened", "malformed", "http-error"} {
		t.Run(kind, func(t *testing.T) {
			file, _ := handoffRequestFile(t, true)
			var posts, gets atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "POST" {
					posts.Add(1)
					json.NewEncoder(w).Encode(handoffStatus(1))
					return
				}
				gets.Add(1)
				s := handoffStatus(0)
				switch kind {
				case "generation":
					s.Generation = "replacement-generation"
				case "revision":
					s.Revision++
				case "reopened":
					s.Closed, s.Drained = false, false
				case "malformed":
					s.Drained = false
				case "http-error":
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				json.NewEncoder(w).Encode(s)
			}))
			defer server.Close()
			var out bytes.Buffer
			handled, err := runPreparationOpsCommand(context.Background(), &controllerclient.Client{URL: server.URL, HTTP: server.Client()}, []string{"managed-preparation-handoff", file}, &out)
			if !handled || err == nil || out.Len() != 0 || posts.Load() != 1 || gets.Load() != 1 {
				t.Fatal("uncertain handoff succeeded, retried control, or resumed", handled, err, out.String(), posts.Load(), gets.Load())
			}
		})
	}
}

func TestManagedHandoffCLICancellationNeverResumes(t *testing.T) {
	file, _ := handoffRequestFile(t, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var posts, gets atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			posts.Add(1)
			json.NewEncoder(w).Encode(handoffStatus(1))
			return
		}
		gets.Add(1)
		cancel()
		json.NewEncoder(w).Encode(handoffStatus(1))
	}))
	defer server.Close()
	var out bytes.Buffer
	handled, err := runPreparationOpsCommand(ctx, &controllerclient.Client{URL: server.URL, HTTP: server.Client()}, []string{"managed-preparation-handoff", file}, &out)
	if !handled || !errors.Is(err, context.Canceled) || out.Len() != 0 || posts.Load() != 1 || gets.Load() != 1 {
		t.Fatal("cancellation changed admission or claimed drain", handled, err, posts.Load(), gets.Load())
	}
	canceled, stop := context.WithCancel(context.Background())
	stop()
	if _, err = waitManagedPreparationDrain(canceled, nil, handoffStatus(1)); !errors.Is(err, context.Canceled) {
		t.Fatal("poll delay did not honor interruption", err)
	}
}

func TestManagedHandoffCLIRejectsResumeBeforeNetwork(t *testing.T) {
	file, _ := handoffRequestFile(t, false)
	if handled, err := runPreparationOpsCommand(context.Background(), nil, []string{"managed-preparation-handoff", file}, new(bytes.Buffer)); !handled || err == nil {
		t.Fatal("handoff accepted an open request")
	}
}
