package controller

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

func ScenarioResourcePolicyHTTPPreservesOperatorReplayAndWire(t *testing.T, constructors HTTPConstructors) {
	c, cfg := ingressFixture(t)
	wire := fcpWire(t, constructors.Plain(c))
	ctx := context.Background()
	request := nextResourcePolicyRequest(t, c, "http-policy")
	fcpStatus(t, wire.generatedWorker.Do(ctx, "GET", "/v1/resource-policy", nil, nil), http.StatusForbidden)
	fcpStatus(t, wire.generatedWorker.Do(ctx, "POST", "/v1/resource-policy", request, nil), http.StatusForbidden)
	if ingressCount(t, c, "requests") != 0 {
		t.Fatal("worker request reached policy mutation")
	}
	send := func(method string, body []byte) (int, string, []byte) {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, method, wire.operator.URL+"/v1/resource-policy", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Content-Type", "application/json")
		response, err := wire.operator.HTTP.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		data, readErr := io.ReadAll(response.Body)
		closeErr := response.Body.Close()
		if readErr != nil || closeErr != nil {
			t.Fatal("policy response IO failed", readErr, closeErr)
		}
		return response.StatusCode, response.Header.Get("Content-Type"), data
	}
	status, contentType, body := send("GET", nil)
	if status != http.StatusOK || contentType != "application/json" || !bytes.Equal(body, append(encoded(cfg.ResourcePolicy), '\n')) {
		t.Fatal("GET policy changed its wire response", status, contentType, string(body))
	}
	for range 2 {
		status, contentType, body = send("POST", encoded(request))
		if status != http.StatusOK || contentType != "application/json" || string(body) != `{"schema_version":1,"received":true}` {
			t.Fatal("POST/replay changed its wire ACK", status, contentType, string(body))
		}
	}
	status, _, body = send("GET", nil)
	if status != http.StatusOK || !bytes.Equal(body, append(encoded(request.Policy), '\n')) {
		t.Fatal("GET policy did not reflect committed operation", status, string(body))
	}
	changed := request
	changed.ExpectedRevision++
	status, _, _ = send("POST", encoded(changed))
	if status != http.StatusBadRequest {
		t.Fatal("changed replay body was accepted", status)
	}
	for _, malformed := range []string{"{", `{"unknown":true}`, `{"schema_version":2}`, strings.Repeat(" ", contracts.MaxMetadataBytes+1)} {
		status, _, _ = send("POST", []byte(malformed))
		if status != http.StatusBadRequest {
			t.Fatal("malformed/oversize policy request changed status", status)
		}
	}
	status, _, _ = send("PUT", encoded(request))
	if status != http.StatusNotFound {
		t.Fatal("unsupported method changed status", status)
	}
	if ingressCount(t, c, "requests") != 1 || ingressCount(t, c, "resource_policies") != 2 {
		t.Fatal("wire replay/refusals changed mutation history")
	}
	if _, err := c.db.Exec("DELETE FROM resource_head"); err != nil {
		t.Fatal(err)
	}
	status, _, _ = send("GET", nil)
	if status != http.StatusNotFound {
		t.Fatal("missing policy read changed status", status)
	}
}
