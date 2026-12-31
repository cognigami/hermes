package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"hermes/internal/controllerclient"
)

func TestManagedHandoffCLIReconfirmsDurableCloseAfterDrainObservation(t *testing.T) {
	for _, kind := range []string{"newer-open-lost-ack", "replacement", "not-drained"} {
		t.Run(kind, func(t *testing.T) {
			file, _ := handoffRequestFile(t, true)
			var posts, gets atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" {
					gets.Add(1)
					// A newer OPEN may have committed without updating RAM after
					// a lost ACK. This current-process status alone is not proof.
					json.NewEncoder(w).Encode(handoffStatus(0))
					return
				}
				if posts.Add(1) == 1 {
					json.NewEncoder(w).Encode(handoffStatus(1))
					return
				}
				s := handoffStatus(0)
				switch kind {
				case "newer-open-lost-ack":
					w.WriteHeader(http.StatusConflict)
					return
				case "replacement":
					s.Generation = "replacement-generation"
				case "not-drained":
					s = handoffStatus(1)
				}
				json.NewEncoder(w).Encode(s)
			}))
			defer server.Close()
			var out bytes.Buffer
			handled, err := runPreparationOpsCommand(context.Background(), &controllerclient.Client{URL: server.URL, HTTP: server.Client()}, []string{"managed-preparation-handoff", file}, &out)
			if !handled || err == nil || out.Len() != 0 || posts.Load() != 2 || gets.Load() != 1 {
				t.Fatal("raw drain status bypassed final durable-intent proof", handled, err, out.String(), posts.Load(), gets.Load())
			}
		})
	}
}

func TestManagedHandoffCLINeverSkipsOrTrustsUnboundClose(t *testing.T) {
	for _, kind := range []string{"wrong-generation", "wrong-revision", "open", "lost-ack"} {
		t.Run(kind, func(t *testing.T) {
			file, _ := handoffRequestFile(t, true)
			var calls atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if r.Method != "POST" || r.URL.Path != "/v1/managed-preparation" {
					t.Error("handoff skipped its close or continued after unknown close")
				}
				s := handoffStatus(0)
				switch kind {
				case "wrong-generation":
					s.Generation = "old-generation"
				case "wrong-revision":
					s.Revision--
				case "open":
					s.Closed, s.Drained = false, false
				case "lost-ack":
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				json.NewEncoder(w).Encode(s)
			}))
			defer server.Close()
			var out bytes.Buffer
			handled, err := runPreparationOpsCommand(context.Background(), &controllerclient.Client{URL: server.URL, HTTP: server.Client()}, []string{"managed-preparation-handoff", file}, &out)
			if !handled || err == nil || out.Len() != 0 || calls.Load() != 1 {
				t.Fatal("unbound/unknown close claimed handoff", handled, err, out.String(), calls.Load())
			}
		})
	}
}
