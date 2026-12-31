package controllerhttp

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"hermes/internal/controller"
)

func TestWorkerBudgetFailureMappingUsesStageBeforeCause(t *testing.T) {
	// The identical cause must map differently according to where it occurred.
	for _, cause := range []error{context.DeadlineExceeded, errors.New("synthetic SQL failure")} {
		for _, lookup := range []bool{false, true} {
			err := cause
			wantCode, wantBody := http.StatusServiceUnavailable, "worker budget unavailable\n"
			if lookup {
				err = errors.Join(&controller.WorkerBudgetLookupError{}, cause)
				wantCode, wantBody = http.StatusForbidden, "original native reservation unavailable\n"
			}
			response := httptest.NewRecorder()
			writeWorkerBudgetFailure(response, err)
			if response.Code != wantCode || response.Body.String() != wantBody || !errors.Is(err, cause) {
				t.Fatal("budget failure stage/cause mapping changed", response.Code, response.Body.String())
			}
		}
	}
}
