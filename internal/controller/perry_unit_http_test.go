package controller

import (
	"context"
	"net/url"
	"testing"

	"hermes/internal/contracts"
)

func ScenarioPerryUnitHTTPUsesOperatorBoundaryAndCachedRepair(t *testing.T, constructors HTTPConstructors) {
	f, run, unit := perryUnitMetadata(t)
	wire := fcpWire(t, constructors.Plain(f.c))
	ctx := context.Background()
	var status contracts.UnitStatus
	path := "/v1/unit-status?run=" + url.QueryEscape(run) + "&unit=" + url.QueryEscape(unit)
	if err := wire.operator.Do(ctx, "GET", path, nil, &status); err != nil || status.SpecDigest == "" || status.InspectionToken == "" {
		t.Fatal("operator unit inspection failed", err)
	}
	fcpStatus(t, wire.generatedWorker.Do(ctx, "GET", path, nil, nil), 403)
	request := contracts.UnitRepairRequest{SchemaVersion: 1, RequestID: "http-unit-extra", RunID: run, UnitID: unit, SpecDigest: status.SpecDigest, ExpectedInspectionToken: status.InspectionToken, GrantAttempts: 1, Reason: "bounded operator HTTP retry"}
	fcpStatus(t, wire.generatedWorker.Do(ctx, "POST", "/v1/unit-repair", request, nil), 403)
	var repaired, replayed contracts.UnitStatus
	if err := wire.operator.Do(ctx, "POST", "/v1/unit-repair", request, &repaired); err != nil {
		t.Fatal(err)
	}
	if err := wire.operator.Do(ctx, "POST", "/v1/unit-repair", request, &replayed); err != nil || repaired.AttemptLimit != replayed.AttemptLimit || repaired.InspectionToken != replayed.InspectionToken {
		t.Fatal("HTTP replay consumed another grant", err)
	}
	if repaired.AttemptLimit != status.AttemptLimit+1 || repaired.AttemptsUsed != status.AttemptsUsed {
		t.Fatal("HTTP grant reset attempt history")
	}
	var policy contracts.ResourcePolicy
	if err := wire.operator.Do(ctx, "GET", "/v1/resource-policy", nil, &policy); err != nil || policy.Revision != f.cfg.ResourcePolicy.Revision {
		t.Fatal("normal policy inspection failed", err)
	}
	fcpStatus(t, wire.generatedWorker.Do(ctx, "GET", "/v1/resource-policy", nil, nil), 403)
}
