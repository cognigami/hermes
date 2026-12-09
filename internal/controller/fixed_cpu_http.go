package controller

import (
	"errors"
	"hermes/internal/contracts"
	"net/http"
)

// HandlerWithApprovals composes the two distinct server-local approvals. CPU
// limits are copied once, never accepted from a request or a mutable registry.
// Nil CPU approval disables new planning only; existing finite read/import and
// workflow metadata paths retain their ordinary behavior.
func (c *Controller) HandlerWithApprovals(workflows *WorkflowAdapterConfig, cpuPlanning *ManagedConfig, logSources ...ManagedLogSource) http.Handler {
	if len(logSources) > 1 {
		panic("one managed log source required")
	}
	var source ManagedLogSource
	if len(logSources) == 1 {
		source = logSources[0]
	}
	var approved *ManagedConfig
	if cpuPlanning != nil {
		copy := *cpuPlanning
		approved = &copy
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { c.serveHTTP(w, r, true, workflows, approved, source) })
}
func (c *Controller) planKaggleCPUHTTP(w http.ResponseWriter, r *http.Request, approval *ManagedConfig) (contracts.FiniteBundleEnvelope, error) {
	var envelope contracts.FiniteBundleEnvelope
	if approval == nil {
		return envelope, ErrFiniteUnavailable
	}
	r.Body = http.MaxBytesReader(w, r.Body, contracts.MaxMetadataBytes)
	var request contracts.KaggleCPUPlanRequest
	if e := contracts.Decode(r.Body, &request); e != nil {
		return envelope, errors.Join(ErrFiniteInvalid, e)
	}
	if e := request.Validate(); e != nil {
		return envelope, errors.Join(ErrFiniteInvalid, e)
	}
	owner, e := c.CreateKaggleCPUSession(r.Context(), *approval, request)
	if e != nil {
		return envelope, e
	}
	return c.FiniteBundle(r.Context(), owner.BundleID)
}
