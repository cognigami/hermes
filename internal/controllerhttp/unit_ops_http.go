package controllerhttp

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"hermes/internal/contracts"
)

// unitOpsHTTP exposes scheduling metadata and explicit operator repairs only.
// It does not discover providers, terminate executions or clear ownership.
func (s *server) unitOpsHTTP(w http.ResponseWriter, r *http.Request, operator bool) bool {
	method := ""
	switch r.URL.Path {
	case "/v1/unit-status":
		method = http.MethodGet
	case "/v1/unit-repair", "/v1/validation-retry":
		method = http.MethodPost
	case "/v1/resource-policy":
		if r.Method != http.MethodGet {
			return false // Existing policy mutation handler retains its contract.
		}
		method = http.MethodGet
	default:
		return false
	}
	if !operator {
		http.Error(w, "operator required", http.StatusForbidden)
		return true
	}
	if r.Method != method {
		w.Header().Set("Allow", method)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return true
	}
	if method == http.MethodPost {
		r.Body = http.MaxBytesReader(w, r.Body, contracts.MaxMetadataBytes)
	}
	var result any
	var err error
	switch r.URL.Path {
	case "/v1/unit-status":
		run, unit := r.URL.Query().Get("run"), r.URL.Query().Get("unit")
		if run == "" || unit == "" || len(run) > 256 || len(unit) > 256 || strings.ContainsAny(run+unit, "\x00\r\n") {
			err = errors.New("bounded run and unit identities required")
		} else {
			result, err = s.controller.UnitStatus(r.Context(), run, unit)
		}
	case "/v1/unit-repair":
		var request contracts.UnitRepairRequest
		if err = contracts.Decode(r.Body, &request); err == nil {
			result, err = s.controller.RepairUnit(r.Context(), request)
		}
	case "/v1/validation-retry":
		var request contracts.ValidationRetryRequest
		if err = contracts.Decode(r.Body, &request); err == nil {
			result, err = s.controller.RetryValidation(r.Context(), request)
		}
	case "/v1/resource-policy":
		result, err = s.controller.ResourcePolicy(r.Context())
	}
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, sql.ErrNoRows) {
			status = http.StatusNotFound
		}
		http.Error(w, err.Error(), status)
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	if err = json.NewEncoder(w).Encode(result); err != nil {
		// The same response-write failure convention as the existing metadata
		// routes: no state transition is inferred from a lost operator reply.
		return true
	}
	return true
}
