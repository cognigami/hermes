// Package controllerhttp adapts authenticated inbound HTTP to controller operations.
package controllerhttp

import (
	"net/http"

	"hermes/internal/controller"
)

// The controller remains the sole concrete authority. This server owns only
// authentication, request/response adaptation and HTTP streaming mechanics.
type server struct {
	controller *controller.Controller
}

// Handler exposes the controller API without workflow registration routes.
func Handler(c *controller.Controller) http.Handler {
	s := &server{controller: c}
	return http.HandlerFunc(s.serve)
}

// HandlerWithWorkflows enables workflow metadata routes after InstallWorkflows.
// Approval is controller-local configuration; nil disables registration/execution,
// but existing workflow status and control remain available.
func HandlerWithWorkflows(c *controller.Controller, approval *controller.WorkflowAdapterConfig) http.Handler {
	s := &server{controller: c}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.serveHTTP(w, r, true, approval, nil)
	})
}

// HandlerWithApprovals composes the two distinct server-local approvals. CPU
// limits are copied once, never accepted from a request or a mutable registry.
// Nil CPU approval disables new planning only; existing finite read/import and
// workflow metadata paths retain their ordinary behavior.
func HandlerWithApprovals(c *controller.Controller, workflows *controller.WorkflowAdapterConfig, cpuPlanning *controller.ManagedConfig, logSources ...controller.ManagedLogSource) http.Handler {
	if len(logSources) > 1 {
		panic("one managed log source required")
	}
	var source controller.ManagedLogSource
	if len(logSources) == 1 {
		source = logSources[0]
	}
	var approved *controller.ManagedConfig
	if cpuPlanning != nil {
		copy := *cpuPlanning
		approved = &copy
	}
	s := &server{controller: c}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.serveHTTP(w, r, true, workflows, approved, source)
	})
}
