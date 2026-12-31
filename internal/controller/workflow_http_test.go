package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func workflowHTTP(t *testing.T, constructors HTTPConstructors, c *Controller, method, path, principal string, approval *WorkflowAdapterConfig, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	if principal != "operator" {
		t.Fatal("mixed workflow scenario requires an authenticated operator")
	}
	wire := workflowWire(t, constructors, c, approval)
	request, err := http.NewRequestWithContext(context.Background(), method, wire.operator.URL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	response, err := wire.operator.HTTP.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	payload, readErr := io.ReadAll(io.LimitReader(response.Body, contracts.MaxMetadataBytes+1))
	closeErr := response.Body.Close()
	if readErr != nil || closeErr != nil {
		t.Fatal("workflow response did not complete", readErr, closeErr)
	}
	recorded := httptest.NewRecorder()
	for key, values := range response.Header {
		recorded.Header()[key] = append([]string(nil), values...)
	}
	recorded.WriteHeader(response.StatusCode)
	if _, err := recorded.Write(payload); err != nil {
		t.Fatal(err)
	}
	return recorded
}

func ScenarioWorkflowHTTPRegistrationReplayAndNoServerApproval(t *testing.T, constructors HTTPConstructors) {
	f := newWorkflowFixture(t, nil)
	before := workflowCount(t, f.c, `SELECT count(*) FROM runs`)
	r := f.registration
	r.WorkflowID = "http-workflow"
	r.RequestID = "http-register"
	r.Initial = workflowGraph("http-initial")
	r.DecisionUnit = r.Initial.Units[0].UnitID
	w := workflowHTTP(t, constructors, f.c, "POST", "/v1/workflows", "operator", nil, encoded(r))
	if w.Code != 503 || workflowCount(t, f.c, `SELECT count(*) FROM runs`) != before {
		t.Fatalf("unapproved graph created: %d %s", w.Code, w.Body)
	}
	// HTTP only compares server-owned approval metadata, never launches a process.
	approval := f.adapter
	approval.Argv = []string{"/not-an-executable-in-http"}
	w = workflowHTTP(t, constructors, f.c, "POST", "/v1/workflows", "operator", &approval, encoded(r))
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("register: %d %s", w.Code, w.Body)
	}
	replay := workflowHTTP(t, constructors, f.c, "POST", "/v1/workflows", "operator", &approval, encoded(r))
	if replay.Code != 200 || replay.Body.String() != w.Body.String() {
		t.Fatalf("request replay: %d %s", replay.Code, replay.Body)
	}
	if n := workflowCount(t, f.c, `SELECT count(*) FROM runs`); n != before+1 {
		t.Fatalf("runs=%d", n)
	}
	r.DecisionPath = "different.json"
	if w = workflowHTTP(t, constructors, f.c, "POST", "/v1/workflows", "operator", &approval, encoded(r)); w.Code != 400 {
		t.Fatalf("conflicting request: %d", w.Code)
	}
	r = f.registration
	r.RequestID = "bad-approval"
	r.WorkflowID = "bad-approval"
	r.Initial = workflowGraph("bad-approval")
	r.DecisionUnit = r.Initial.Units[0].UnitID
	r.RuntimeDigest = contracts.Hash([]byte("not-server-approved"))
	if w = workflowHTTP(t, constructors, f.c, "POST", "/v1/workflows", "operator", &approval, encoded(r)); w.Code != 400 {
		t.Fatalf("body chose runtime approval: %d", w.Code)
	}
	if n := workflowCount(t, f.c, `SELECT count(*) FROM runs`); n != before+1 {
		t.Fatalf("bad approval registered graph: %d", n)
	}
}
func ScenarioWorkflowHTTPRejectsMalformedAndOversizeBodies(t *testing.T, constructors HTTPConstructors) {
	f := newWorkflowFixture(t, nil)
	for _, path := range []string{"/v1/workflows", "/v1/workflows/control"} {
		for _, body := range []string{`{`, `{}`, `{"schema_version":2}`, `{"schema_version":1,"argv":["/request-selected-runtime"]}`, `{"schema_version":1,"schema_version":1}`, `{} {}`, strings.Repeat(" ", contracts.MaxMetadataBytes+1)} {
			w := workflowHTTP(t, constructors, f.c, "POST", path, "operator", &f.adapter, []byte(body))
			if w.Code != 400 {
				t.Fatalf("%s malformed body: %d %s", path, w.Code, w.Body)
			}
		}
	}
	if n := workflowCount(t, f.c, `SELECT count(*) FROM runs`); n != 1 {
		t.Fatalf("malformed request changed graphs: %d", n)
	}
}
func ScenarioWorkflowHTTPStatusAndControlWithoutRuntime(t *testing.T, constructors HTTPConstructors) {
	f := newWorkflowFixture(t, nil)
	for _, tc := range []struct {
		path   string
		status int
	}{{"/v1/workflows/status", 400}, {"/v1/workflows/status?workflow=missing", 404}, {"/v1/workflows/status?workflow=workflow", 200}} {
		w := workflowHTTP(t, constructors, f.c, "GET", tc.path, "operator", nil, nil)
		if w.Code != tc.status {
			t.Fatalf("%s: %d %s", tc.path, w.Code, w.Body)
		}
		if tc.status == 200 {
			var s contracts.WorkflowStatus
			if err := json.Unmarshal(w.Body.Bytes(), &s); err != nil || !strings.Contains(s.Reason, "unavailable") {
				t.Fatalf("unconfigured explanation: %+v %v", s, err)
			}
		}
	}
	// Public status now projects waiting reasons; inspect raw metadata to prove
	// GET did not persist that explanation or the missing-approval annotation.
	tx, err := f.c.db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	recorded, err := workflowStatus(tx, "workflow")
	tx.Rollback()
	if err != nil || recorded.Reason != "" {
		t.Fatalf("GET mutated recorded status: %+v %v", recorded, err)
	}
	stop := contracts.WorkflowControl{SchemaVersion: 1, RequestID: "http-stop", WorkflowID: "workflow", ExpectedRevision: 1, Action: "stop", TerminateAt: time.Now().Add(time.Minute)}
	w := workflowHTTP(t, constructors, f.c, "POST", "/v1/workflows/control", "operator", nil, encoded(stop))
	if w.Code != 200 {
		t.Fatalf("stop: %d %s", w.Code, w.Body)
	}
	replay := workflowHTTP(t, constructors, f.c, "POST", "/v1/workflows/control", "operator", nil, encoded(stop))
	if replay.Code != 200 || replay.Body.String() != w.Body.String() {
		t.Fatalf("stop replay: %d %s", replay.Code, replay.Body)
	}
	resume := contracts.WorkflowControl{SchemaVersion: 1, RequestID: "http-resume", WorkflowID: "workflow", ExpectedRevision: 2, Action: "resume"}
	if w = workflowHTTP(t, constructors, f.c, "POST", "/v1/workflows/control", "operator", nil, encoded(resume)); w.Code != 200 {
		t.Fatalf("resume: %d %s", w.Code, w.Body)
	}
	if n := workflowCount(t, f.c, `SELECT count(*) FROM target_controls WHERE kind='run' AND target='first' AND action='drain'`); n != 1 {
		t.Fatal("HTTP resume reopened independent run drain")
	}
	missing := stop
	missing.RequestID = "missing-control"
	missing.WorkflowID = "missing"
	if w = workflowHTTP(t, constructors, f.c, "POST", "/v1/workflows/control", "operator", nil, encoded(missing)); w.Code != 404 {
		t.Fatalf("missing control: %d %s", w.Code, w.Body)
	}
	if _, err = f.c.db.Exec(`UPDATE workflows SET state='completed',reason='application prescribed stop' WHERE id='workflow'`); err != nil {
		t.Fatal(err)
	}
	w = workflowHTTP(t, constructors, f.c, "GET", "/v1/workflows/status?workflow=workflow", "operator", nil, nil)
	var completed contracts.WorkflowStatus
	if err = json.Unmarshal(w.Body.Bytes(), &completed); w.Code != 200 || err != nil || completed.Reason != "application prescribed stop" {
		t.Fatalf("completed reason overwritten: %d %+v %v", w.Code, completed, err)
	}
}
