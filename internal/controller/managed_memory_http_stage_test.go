package controller

import (
	"context"
	"io"
	"net/http"
	"testing"

	"hermes/internal/contracts"
)

func boundaryMemoryHTTPFailure(t *testing.T, constructors HTTPConstructors, c *Controller, ownerID string, wantStatus int, wantBody string) {
	t.Helper()
	wire := fcpWire(t, constructors.Plain(c))
	response, err := wire.operator.HTTP.Get(wire.operator.URL + "/v1/managed-sessions/" + ownerID + "/memory-status")
	if err != nil {
		t.Fatal(err)
	}
	body, readErr := io.ReadAll(io.LimitReader(response.Body, contracts.MaxMetadataBytes+1))
	closeErr := response.Body.Close()
	if readErr != nil || closeErr != nil {
		t.Fatal("memory error response did not complete", readErr, closeErr)
	}
	if response.StatusCode != wantStatus || string(body) != wantBody+"\n" {
		t.Fatal("memory failure changed stage-specific status or safe wording", response.StatusCode, string(body))
	}
	if response.Header.Get("Content-Type") != "text/plain; charset=utf-8" {
		t.Fatal("memory failure changed the existing metadata error header", response.Header)
	}
}

func ScenarioManagedMemoryHTTPPreservesFailureStages(t *testing.T, constructors HTTPConstructors) {
	t.Run("missing-owner", func(t *testing.T) {
		c, _ := ingressFixture(t)
		boundaryMemoryHTTPFailure(t, constructors, c, "missing-owner", http.StatusNotFound, "managed session not found")
	})
	t.Run("existing-owner-missing-projection-dependency", func(t *testing.T) {
		f, owner, _, _ := memoryCollectionFixture(t, 1)
		boundaryMemoryMissingBundle(t, f.c, owner)
		boundaryMemoryHTTPFailure(t, constructors, f.c, owner.ID, http.StatusInternalServerError, "managed memory metadata unavailable")
	})
	t.Run("owner-load-after-close", func(t *testing.T) {
		c, _ := ingressFixture(t)
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		boundaryMemoryHTTPFailure(t, constructors, c, "missing-owner", http.StatusInternalServerError, "managed session metadata unavailable")
	})
}

func ScenarioManagedMemoryHTTPOptionalDiagnosticAbsenceSucceeds(t *testing.T, constructors HTTPConstructors) {
	f, owner, _, _ := memoryCollectionFixture(t, 1)
	wire := fcpWire(t, constructors.Plain(f.c))
	requests := ingressCount(t, f.c, "requests")
	var status ManagedMemoryStatus
	if err := wire.operator.Do(context.Background(), http.MethodGet, "/v1/managed-sessions/"+owner.ID+"/memory-status", nil, &status); err != nil || status.Validate(owner.ID) != nil || status.Status != "not_collected" || status.Document != nil {
		t.Fatal("optional diagnostic absence failed its successful wire projection", status, err)
	}
	if ingressCount(t, f.c, "managed_memory_diagnostics") != 0 || ingressCount(t, f.c, "requests") != requests {
		t.Fatal("optional diagnostic wire read changed observations or request history")
	}
}
