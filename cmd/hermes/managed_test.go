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

func managedCLIStatus(id string) controller.ManagedSession {
	return controller.ManagedSession{ID: id, BundleID: "original-bundle", BundleDigest: contracts.Hash([]byte("original-bundle")), ProviderKind: "kaggle_cpu4_planned", StageKey: "original-input", SubmissionKey: "original-execution", WorkersPerSession: 1, Phase: controller.ManagedSubmitting, Input: &kaggle.Ref{Owner: "inputs", Slug: "private-input", Version: 1, Private: true}, CandidateExecution: &kaggle.Ref{Owner: "owner", Slug: "private-execution", Version: 7, Private: true}, PreparedSource: &contracts.Artifact{Digest: contracts.Hash([]byte("original source")), Size: 15, MediaType: "text/x-python"}, LastError: "source correlation HTTP429", SlotHeld: true, NextDue: time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC), OperationRevision: 3}
}

func TestManagedCLIExactEscapedIDAndUnchangedMetadata(t *testing.T) {
	id := "owner?slot=one&value#fragment%+ space"
	want := managedCLIStatus(id)
	calls := 0
	client := workflowCLIClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodGet || r.URL.EscapedPath() != "/v1/managed-sessions/"+url.PathEscape(id) || r.URL.Path != "/v1/managed-sessions/"+id || r.URL.RawQuery != "" || r.URL.Fragment != "" {
			t.Error("managed ID was not one literal escaped path segment", r.Method, r.URL)
		}
		if r.ContentLength != 0 {
			t.Error("metadata GET sent a body")
		}
		json.NewEncoder(w).Encode(want)
	})
	var out bytes.Buffer
	handled, err := runManagedCommand(context.Background(), client, []string{"managed-status", id}, &out)
	if !handled || err != nil {
		t.Fatal("managed command failed", handled, err)
	}
	var got controller.ManagedSession
	if err := contracts.Decode(&out, &got); err != nil {
		t.Fatal(err)
	}
	expected, _ := json.Marshal(want)
	actual, _ := json.Marshal(got)
	if !bytes.Equal(expected, actual) || calls != 1 {
		t.Fatal("metadata/phase/error/source/candidate changed or request repeated")
	}
}

func TestManagedCLIRejectsInvalidArityAndIDsBeforeIO(t *testing.T) {
	for _, args := range [][]string{{"managed-status"}, {"managed-status", "one", "two"}, {"managed-status", ""}, {"managed-status", strings.Repeat("x", 257)}, {"managed-status", "nested/id"}, {"managed-status", "nul\x00id"}, {"managed-status", "line\nid"}, {"managed-status", "line\rid"}} {
		var out bytes.Buffer
		handled, err := runManagedCommand(context.Background(), nil, args, &out)
		if !handled || err == nil || out.Len() != 0 {
			t.Fatal("invalid managed command reached IO or invented output", handled, err)
		}
	}
	for _, args := range [][]string{nil, {"status", "run"}, {"workflow-status", "workflow"}} {
		var out bytes.Buffer
		if handled, err := runManagedCommand(context.Background(), nil, args, &out); handled || err != nil || out.Len() != 0 {
			t.Fatal("unrelated command changed", handled, err)
		}
	}
}

func TestManagedCLIPropagatesHTTPAndProtocolFailuresWithoutOutput(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusTooManyRequests, http.StatusInternalServerError} {
		calls := 0
		client := workflowCLIClient(t, func(w http.ResponseWriter, r *http.Request) { calls++; http.Error(w, "status unavailable", status) })
		var out bytes.Buffer
		handled, err := runManagedCommand(context.Background(), client, []string{"managed-status", "owner"}, &out)
		var failure *controllerclient.HTTPError
		if !handled || !errors.As(err, &failure) || failure.Status != status || calls != 1 || out.Len() != 0 {
			t.Fatal("HTTP failure retried/hidden or printed default metadata", handled, err, calls)
		}
	}
	for _, body := range []string{`{}`, `{"id":"different-owner"}`, `{"id":"owner","input_stage":{"token":"PRIVATE-CAPABILITY-SENTINEL"}}`, `{"id":"owner"} {}`, `{`} {
		client := workflowCLIClient(t, func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(body)) })
		var out bytes.Buffer
		handled, err := runManagedCommand(context.Background(), client, []string{"managed-status", "owner"}, &out)
		if !handled || !errors.Is(err, controllerclient.ErrProtocol) || out.Len() != 0 {
			t.Fatal("invalid response printed partial or incompatible metadata", handled, err)
		}
		if strings.Contains(err.Error(), "PRIVATE-CAPABILITY-SENTINEL") {
			t.Fatal("protocol error exposed private capability")
		}
	}
}

type managedCLIWriteFailure struct{ err error }

func (w managedCLIWriteFailure) Write([]byte) (int, error) { return 0, w.err }
func TestManagedCLIPreservesExactExecutionAndWriterFailure(t *testing.T) {
	want := managedCLIStatus("owner")
	want.Phase = controller.ManagedRunning
	want.LastError = ""
	execution := *want.CandidateExecution
	want.Execution = &execution
	client := workflowCLIClient(t, func(w http.ResponseWriter, r *http.Request) { json.NewEncoder(w).Encode(want) })
	var out bytes.Buffer
	if _, err := runManagedCommand(context.Background(), client, []string{"managed-status", want.ID}, &out); err != nil {
		t.Fatal(err)
	}
	var got controller.ManagedSession
	if err := contracts.Decode(&out, &got); err != nil || got.Execution == nil || *got.Execution != execution || got.CandidateExecution == nil || *got.CandidateExecution != *want.CandidateExecution || got.Phase != want.Phase {
		t.Fatal("lost exact confirmed/candidate execution", err)
	}
	failure := errors.New("stdout write failed")
	if _, err := runManagedCommand(context.Background(), client, []string{"managed-status", want.ID}, managedCLIWriteFailure{failure}); !errors.Is(err, failure) {
		t.Fatal("stdout error hidden", err)
	}
}
