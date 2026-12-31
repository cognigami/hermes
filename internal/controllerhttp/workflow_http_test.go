package controllerhttp

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"hermes/internal/controller"
)

func workflowHTTP(t *testing.T, c *server, method, path, principal string, approval *controller.WorkflowAdapterConfig, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, path, bytes.NewReader(body))
	w := httptest.NewRecorder()
	if !c.serveWorkflowHTTP(w, r, principal, approval) {
		t.Fatalf("workflow route unhandled: %s", path)
	}
	return w
}

type workflowUnreadBody struct{}

func (workflowUnreadBody) Read([]byte) (int, error) { panic("unauthorized/unrelated body read") }
func (workflowUnreadBody) Close() error             { return nil }

var _ io.ReadCloser = workflowUnreadBody{}

func TestWorkflowHTTPDispatchAndOperatorBoundary(t *testing.T) {
	c := &server{controller: &controller.Controller{}}
	for _, path := range []string{"/v1/runs", "/v1/workflows-other", "/v1/workflow", "/"} {
		r := httptest.NewRequest("POST", path, nil)
		r.Body = workflowUnreadBody{}
		w := httptest.NewRecorder()
		if c.serveWorkflowHTTP(w, r, "operator", nil) || w.Body.Len() != 0 || len(w.Header()) != 0 {
			t.Fatalf("unrelated route affected: %s", path)
		}
	}
	for _, principal := range []string{"worker:local", "unknown", ""} {
		for _, path := range []string{"/v1/workflows", "/v1/workflows/control", "/v1/workflows/status?workflow=known", "/v1/workflows/unknown"} {
			r := httptest.NewRequest("POST", path, nil)
			r.Body = workflowUnreadBody{}
			w := httptest.NewRecorder()
			if !c.serveWorkflowHTTP(w, r, principal, nil) || w.Code != http.StatusForbidden {
				t.Fatalf("principal %q route %s: %d", principal, path, w.Code)
			}
		}
	}
	if w := workflowHTTP(t, c, "POST", "/v1/workflows/unknown", "operator", nil, nil); w.Code != 404 {
		t.Fatal(w.Code)
	}
	for _, tc := range []struct{ method, path, allow string }{{"GET", "/v1/workflows", "POST"}, {"GET", "/v1/workflows/control", "POST"}, {"POST", "/v1/workflows/status", "GET"}} {
		w := workflowHTTP(t, c, tc.method, tc.path, "operator", nil, nil)
		if w.Code != 405 || w.Header().Get("Allow") != tc.allow {
			t.Fatalf("wrong method: %d %v", w.Code, w.Header())
		}
	}
}
