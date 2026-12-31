package controllerhttp

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"hermes/internal/contracts"
	"hermes/internal/controller"
)

func (s *server) preparationRoute(w http.ResponseWriter, r *http.Request, operator bool) bool {
	path := r.URL.Path
	if path != "/v1/managed-preparation" && path != "/v1/preparation-retire" && !strings.HasPrefix(path, "/v1/preparations/") {
		return false
	}
	if !operator {
		http.Error(w, "operator required", http.StatusForbidden)
		return true
	}
	var result any
	var err error
	switch {
	case path == "/v1/managed-preparation" && r.Method == http.MethodGet:
		result, err = s.controller.ManagedPreparationStatus(r.Context())
	case path == "/v1/managed-preparation" && r.Method == http.MethodPost:
		var request contracts.ManagedPreparationControl
		r.Body = http.MaxBytesReader(w, r.Body, contracts.MaxMetadataBytes)
		err = contracts.Decode(r.Body, &request)
		if err == nil {
			err = request.Validate()
		}
		if err == nil {
			result, err = s.controller.ControlManagedPreparation(r.Context(), request)
		}
	case path == "/v1/preparation-retire" && r.Method == http.MethodPost:
		var request contracts.PreparationRetireRequest
		r.Body = http.MaxBytesReader(w, r.Body, contracts.MaxMetadataBytes)
		err = contracts.Decode(r.Body, &request)
		if err == nil {
			err = request.Validate()
		}
		if err == nil {
			result, err = s.controller.RetireManagedPreparation(r.Context(), request)
		}
	case strings.HasPrefix(path, "/v1/preparations/") && r.Method == http.MethodGet:
		result, err = s.controller.InspectManagedPreparation(r.Context(), strings.TrimPrefix(path, "/v1/preparations/"))
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return true
	}
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, controller.ErrManagedPreparationConflict) {
			status = http.StatusConflict
		}
		if errors.Is(err, sql.ErrNoRows) {
			status = http.StatusNotFound
		}
		// Never expose private checkpoint/store errors (or capability causes).
		http.Error(w, "managed preparation request refused or metadata unavailable", status)
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
	return true
}
