package controllerhttp

import (
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/controller"
	"net/http"
)

func (s *server) planKaggleCPUHTTP(w http.ResponseWriter, r *http.Request, approval *controller.ManagedConfig) (contracts.FiniteBundleEnvelope, error) {
	var envelope contracts.FiniteBundleEnvelope
	if approval == nil {
		return envelope, controller.ErrFiniteUnavailable
	}
	r.Body = http.MaxBytesReader(w, r.Body, contracts.MaxMetadataBytes)
	var request contracts.KaggleCPUPlanRequest
	if e := contracts.Decode(r.Body, &request); e != nil {
		return envelope, errors.Join(controller.ErrFiniteInvalid, e)
	}
	if e := request.Validate(); e != nil {
		return envelope, errors.Join(controller.ErrFiniteInvalid, e)
	}
	owner, e := s.controller.CreateKaggleCPUSession(r.Context(), *approval, request)
	if e != nil {
		return envelope, e
	}
	return s.controller.FiniteBundle(r.Context(), owner.BundleID)
}
