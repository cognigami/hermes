package controller

import (
	"context"
	"net/http"
	"testing"
)

// HTTPConstructors is a per-invocation, test-only transport adapter. Private
// scenarios retain their SQL/fault assertions without a production dependency
// from controller back to its inbound HTTP package.
type HTTPConstructors struct {
	Plain     func(*Controller) http.Handler
	Workflows func(*Controller, *WorkflowAdapterConfig) http.Handler
	Approvals func(*Controller, *WorkflowAdapterConfig, *ManagedConfig, ...ManagedLogSource) http.Handler
}

// ScenarioHTTPConstructorModes demonstrates per-invocation adapters for all
// constructor modes using real authenticated transport, not a handler stub.
func ScenarioHTTPConstructorModes(t *testing.T, constructors HTTPConstructors) {
	c, _ := ingressFixture(t)
	for _, tc := range []struct {
		name                 string
		handler              http.Handler
		registration, status int
	}{
		{"plain", constructors.Plain(c), http.StatusNotFound, http.StatusNotFound},
		{"workflows-without-approval", constructors.Workflows(c, nil), http.StatusServiceUnavailable, http.StatusBadRequest},
		{"approvals-without-approval", constructors.Approvals(c, nil, nil), http.StatusServiceUnavailable, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := fcpWire(t, tc.handler)
			fcpStatus(t, wire.operator.Do(context.Background(), http.MethodPost, "/v1/workflows", nil, nil), tc.registration)
			// Enabled status routes validate the missing ID even without adapter
			// approval; the plain constructor does not install those routes.
			fcpStatus(t, wire.operator.Do(context.Background(), http.MethodGet, "/v1/workflows/status", nil, nil), tc.status)
		})
	}
}
