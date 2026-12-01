package controller

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"hermes/internal/contracts"
)

func perryUnitMetadata(t *testing.T) (*fcFixture, string, string) {
	t.Helper()
	f := fcNew(t)
	fcSubmit(t, f.c, "unit-ops", nil)
	var run, unit string
	if err := f.c.db.QueryRow("SELECT run_id,unit_id FROM run_units ORDER BY run_id,unit_id LIMIT 1").Scan(&run, &unit); err != nil {
		t.Fatal(err)
	}
	return f, run, unit
}
func perryUnitRepairRequest(t *testing.T, c *Controller, run, unit, id string) contracts.UnitRepairRequest {
	t.Helper()
	s, err := c.UnitStatus(context.Background(), run, unit)
	if err != nil {
		t.Fatal(err)
	}
	return contracts.UnitRepairRequest{SchemaVersion: 1, RequestID: id, RunID: run, UnitID: unit, SpecDigest: s.SpecDigest, ExpectedInspectionToken: s.InspectionToken, Reason: "synthetic operational recovery"}
}
func TestPerryUnitRepairExtraAttemptIsAtomicIdempotentAndPersistent(t *testing.T) {
	f, run, unit := perryUnitMetadata(t)
	ctx := context.Background()
	if _, err := f.c.db.Exec("INSERT INTO unit_attempts VALUES(?,?,?,'attempt budget exhausted',0)", run, unit, f.c.cfg.MaxAttempts); err != nil {
		t.Fatal(err)
	}
	request := perryUnitRepairRequest(t, f.c, run, unit, "grant-once")
	request.GrantAttempts = 1
	repaired, err := f.c.RepairUnit(ctx, request)
	if err != nil || repaired.AttemptsUsed != f.c.cfg.MaxAttempts || repaired.AttemptLimit != f.c.cfg.MaxAttempts+1 || repaired.OperationalReason != "" {
		t.Fatal("explicit extra attempt did not preserve the real counter", err)
	}
	replay, err := f.c.RepairUnit(ctx, request)
	if err != nil || !bytes.Equal(encoded(repaired), encoded(replay)) {
		t.Fatal("same request replay did not reuse original outcome", err)
	}
	stale := request
	stale.RequestID = "stale-new-request"
	if _, err = f.c.RepairUnit(ctx, stale); !errors.Is(err, ErrUnitInspectionConflict) {
		t.Fatal("old inspection granted another attempt", err)
	}
	changed := request
	changed.GrantAttempts = 0
	if _, err = f.c.RepairUnit(ctx, changed); err == nil {
		t.Fatal("same id accepted changed repair body")
	}
	if ingressCount(t, f.c, "resource_failures") != 0 || ingressCount(t, f.c, "assignments") != 0 {
		t.Fatal("operator grant fabricated failure evidence or computation")
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	after, err := c.UnitStatus(ctx, run, unit)
	if err != nil || after.AttemptsUsed != repaired.AttemptsUsed || after.AttemptLimit != repaired.AttemptLimit {
		t.Fatal("repair budget did not survive reopen", err)
	}
}
func TestPerryUnitRepairOnlyRaisesFutureApprovedFloorAndExclusivity(t *testing.T) {
	f, run, unit := perryUnitMetadata(t)
	request := perryUnitRepairRequest(t, f.c, run, unit, "raise-floor")
	minimum := contracts.ResourceVector{MemoryBytes: 128 << 20}
	request.Minimum = &minimum
	request.RequireExclusive = true
	after, err := f.c.RepairUnit(context.Background(), request)
	if err != nil || !after.RequireExclusive || after.Minimum.MemoryBytes != minimum.MemoryBytes {
		t.Fatal("operational floor not applied", err)
	}
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	floor, err := readUnitOperationalFloor(tx, run, unit)
	if err != nil {
		t.Fatal(err)
	}
	if floor.fits(f.cfg.ResourcePolicy.Profiles[0]) || !floor.fits(f.cfg.ResourcePolicy.Profiles[1]) {
		t.Fatal("floor/exclusive did not use approved allocation shapes")
	}
	tx.Rollback()
	lower := perryUnitRepairRequest(t, f.c, run, unit, "lower-floor")
	small := contracts.ResourceVector{MemoryBytes: 64 << 20}
	lower.Minimum = &small
	if _, err = f.c.RepairUnit(context.Background(), lower); err == nil {
		t.Fatal("operational minimum decreased")
	}
	noCapacity := perryUnitRepairRequest(t, f.c, run, unit, "invent-capacity")
	huge := contracts.ResourceVector{MemoryBytes: 16 << 30}
	noCapacity.Minimum = &huge
	if _, err = f.c.RepairUnit(context.Background(), noCapacity); err == nil {
		t.Fatal("repair invented approved capacity")
	}
	if ingressCount(t, f.c, "resource_failures") != 0 {
		t.Fatal("operational override fabricated OOM evidence")
	}
}
func perryRetainedCandidate(t *testing.T) (*fcFixture, string, string, string) {
	t.Helper()
	f := fcNew(t)
	fcSubmit(t, f.c, "retained-unit-ops", nil)
	_, envelope := fcPlan(t, f)
	member := envelope.Bundle.Members[0]
	a := *member.Work.Assignment
	candidate, data := singleCandidate(a, member.Work.Units[0])
	digest, _ := contracts.Digest(candidate)
	artifact := candidate.Files[0].Artifact
	if err := f.c.PublishFiniteArtifact(context.Background(), envelope.BundleDigest, member.AssignmentDigest, a.AssignmentID, artifact.Digest, artifact.Size, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	report := contracts.CandidateReport{Receipt: finiteReceipt(a, "unit-ops-raw"), Candidate: candidate}
	if _, err := f.c.ImportFiniteCandidate(context.Background(), envelope.BundleDigest, report); err != nil {
		t.Fatal(err)
	}
	inventory := finiteNoStart(envelope, member)
	inventory.Reconciliation.ProcessStarted = true
	inventory.Reconciliation.Started = []string{candidate.UnitID}
	inventory.Reconciliation.CandidateDigests = []string{digest}
	inventory.Final.NeverStarted = nil
	inventory.Final.Completed = []string{candidate.UnitID}
	if _, err := f.c.ImportFiniteFinal(context.Background(), inventory); err != nil {
		t.Fatal(err)
	}
	return f, a.RunID, candidate.UnitID, digest
}
func TestPerryUnitRepairNeverClearsOwnedOrRetainedWork(t *testing.T) {
	f := fcNew(t)
	fcSubmit(t, f.c, "owned-repair", nil)
	_, envelope := fcPlan(t, f)
	member := envelope.Bundle.Members[0]
	run, unit := member.Work.Assignment.RunID, member.Work.Units[0].UnitID
	request := perryUnitRepairRequest(t, f.c, run, unit, "cannot-clear-owner")
	request.GrantAttempts = 1
	before := ingressCount(t, f.c, "owners")
	if _, err := f.c.RepairUnit(context.Background(), request); !errors.Is(err, ErrUnitRepairUnsafe) {
		t.Fatal("live original ownership was cleared", err)
	}
	if ingressCount(t, f.c, "owners") != before || ingressCount(t, f.c, "unit_operational_overrides") != 0 {
		t.Fatal("failed owned repair mutated authority")
	}
	retained, r, u, digest := perryRetainedCandidate(t)
	request = perryUnitRepairRequest(t, retained.c, r, u, "cannot-recompute-retained")
	if _, err := retained.c.RepairUnit(context.Background(), request); err == nil {
		t.Fatal("usable candidate was replaced with recomputation")
	}
	if _, err := retained.c.db.Exec("UPDATE candidates SET state='rejected',reason='domain verdict' WHERE digest=?", digest); err != nil {
		t.Fatal(err)
	}
	request = perryUnitRepairRequest(t, retained.c, r, u, "cannot-clear-domain-verdict")
	request.GrantAttempts = 1
	if _, err := retained.c.RepairUnit(context.Background(), request); err == nil {
		t.Fatal("operational repair erased domain rejection")
	}
}
func TestPerryValidationRetryPreservesAttemptsAndRequiresPositiveCleanup(t *testing.T) {
	f, run, unit, digest := perryRetainedCandidate(t)
	ctx := context.Background()
	if _, err := f.c.db.Exec("UPDATE candidates SET state='operational_failed',attempts=3,reason='temporary validator failure' WHERE digest=?", digest); err != nil {
		t.Fatal(err)
	}
	status, err := f.c.UnitStatus(ctx, run, unit)
	if err != nil {
		t.Fatal(err)
	}
	request := contracts.ValidationRetryRequest{SchemaVersion: 1, RequestID: "validator-extra-once", RunID: run, UnitID: unit, SpecDigest: status.SpecDigest, ExpectedInspectionToken: status.InspectionToken, CandidateDigest: digest, GrantAttempts: 1, Reason: "synthetic validator recovery"}
	claim, err := f.c.ReserveControllerChild(ctx, "validator", digest, contracts.ResourceVector{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.c.RetryValidation(ctx, request); err == nil {
		t.Fatal("unexited validator was ignored")
	}
	if ingressCount(t, f.c, "candidate_retry_grants") != 0 {
		t.Fatal("failed cleanup guard consumed a grant")
	}
	if err = claim.ReserveScratch(ctx, "validation-"+claim.id, 32); err != nil {
		t.Fatal(err)
	}
	if err = claim.CancelBeforeStart(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = f.c.RetryValidation(ctx, request); err == nil {
		t.Fatal("positive child exit incorrectly discarded retained scratch")
	}
	if err = claim.CleanupScratch(ctx); err != nil {
		t.Fatal(err)
	}
	result, err := f.c.RetryValidation(ctx, request)
	if err != nil {
		t.Fatal("positive cleanup did not permit exact candidate retry", err)
	}
	var attempts int
	var state string
	if err = f.c.db.QueryRow("SELECT attempts,state FROM candidates WHERE digest=?", digest).Scan(&attempts, &state); err != nil || attempts != 3 || state != "pending" {
		t.Fatal("validator retry reset history or lost queue entry", err)
	}
	replay, err := f.c.RetryValidation(ctx, request)
	if err != nil || !bytes.Equal(encoded(result), encoded(replay)) {
		t.Fatal("validation grant replay was not idempotent", err)
	}
	if ingressCount(t, f.c, "acceptances") != 0 || ingressCount(t, f.c, "resource_failures") != 0 {
		t.Fatal("validation retry fabricated acceptance or resource failure")
	}
}

func TestPerryValidationRetryDoesNotNudgeAutomaticBudget(t *testing.T) {
	for _, grant := range []int{0, 1} {
		t.Run(map[int]string{0: "no-grant", 1: "extra-grant"}[grant], func(t *testing.T) {
			f, run, unit, digest := perryRetainedCandidate(t)
			ctx := context.Background()
			if _, err := f.c.db.Exec("UPDATE candidates SET state='operational_failed',attempts=1,reason='automatic retry remains' WHERE digest=?", digest); err != nil {
				t.Fatal(err)
			}
			before, err := f.c.UnitStatus(ctx, run, unit)
			if err != nil {
				t.Fatal(err)
			}
			requests := ingressCount(t, f.c, "requests")
			queue := ingressCount(t, f.c, "readiness_queue")
			request := contracts.ValidationRetryRequest{SchemaVersion: 1, RequestID: "not-an-auto-nudge", RunID: run, UnitID: unit, SpecDigest: before.SpecDigest, ExpectedInspectionToken: before.InspectionToken, CandidateDigest: digest, GrantAttempts: grant, Reason: "automatic retry must remain automatic"}
			if _, err = f.c.RetryValidation(ctx, request); err == nil {
				t.Fatal("manual recovery nudged an automatically eligible candidate")
			}
			after, err := f.c.UnitStatus(ctx, run, unit)
			if err != nil || !bytes.Equal(encoded(before), encoded(after)) {
				t.Fatal("rejected automatic nudge mutated unit/candidate facts", err)
			}
			if ingressCount(t, f.c, "requests") != requests || ingressCount(t, f.c, "readiness_queue") != queue || ingressCount(t, f.c, "candidate_retry_grants") != 0 {
				t.Fatal("rejected automatic nudge consumed cache/grant/queue authority")
			}
		})
	}
}

func TestPerryUnitRepairRejectsStaleNewOwnerAndImmutableAcceptance(t *testing.T) {
	f, run, unit := perryUnitMetadata(t)
	stale := perryUnitRepairRequest(t, f.c, run, unit, "stale-owner-inspection")
	fcPlan(t, f)
	if _, err := f.c.RepairUnit(context.Background(), stale); !errors.Is(err, ErrUnitInspectionConflict) {
		t.Fatal("new assignment ownership did not stale inspection", err)
	}
	retained, r, u, digest := perryRetainedCandidate(t)
	if _, err := retained.c.db.Exec("UPDATE candidates SET state='valid' WHERE digest=?", digest); err != nil {
		t.Fatal(err)
	}
	if _, err := retained.c.db.Exec("INSERT INTO acceptances VALUES(?,?,?,?,?)", r, u, digest, retained.cfg.Validator, []byte(`{"valid":true}`)); err != nil {
		t.Fatal(err)
	}
	request := perryUnitRepairRequest(t, retained.c, r, u, "immutable-accepted")
	request.GrantAttempts = 1
	if _, err := retained.c.RepairUnit(context.Background(), request); !errors.Is(err, ErrUnitRepairUnsafe) {
		t.Fatal("accepted unit acquired new scheduling rights", err)
	}
	validation := contracts.ValidationRetryRequest{SchemaVersion: 1, RequestID: "immutable-accepted-validation", RunID: r, UnitID: u, SpecDigest: request.SpecDigest, ExpectedInspectionToken: request.ExpectedInspectionToken, CandidateDigest: digest, GrantAttempts: 1, Reason: "cannot replace canonical acceptance"}
	if _, err := retained.c.RetryValidation(context.Background(), validation); !errors.Is(err, ErrUnitRepairUnsafe) {
		t.Fatal("accepted canonical result was retried", err)
	}
	if ingressCount(t, retained.c, "unit_operational_overrides") != 0 || ingressCount(t, retained.c, "candidate_retry_grants") != 0 || ingressCount(t, retained.c, "acceptances") != 1 {
		t.Fatal("accepted repair rejection changed authority")
	}
}
