package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func standingCPURequest() contracts.StandingCPUPlanRequest {
	return contracts.StandingCPUPlanRequest{SchemaVersion: 1, ServiceID: "synthetic-standing-service", Ordinal: 1, ConfigurationDigest: contracts.Hash([]byte("frozen nonsecret template")), MemberLimit: 1, StopAfterMillis: 1000, TerminateAfterMillis: 2000, HandoffAfterMillis: 3000}
}
func standingCPUWaitUntil(t *testing.T, deadline time.Time) {
	t.Helper()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	<-timer.C
}
func standingCPUCacheCount(t *testing.T, c *Controller) int {
	t.Helper()
	var count int
	if err := c.db.QueryRow("SELECT count(*) FROM requests WHERE principal='managed-standing-kaggle-cpu4'").Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}
func TestStandingCPUFreshWindowsAndPrivateIndexedProvenance(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	fcSubmit(t, f.c, "standing-independent", nil)
	request := standingCPURequest()
	cfg := ManagedConfig{MaxSessions: 2, WorkersPerSession: 1}
	var opens atomic.Int64
	f.c.store.TestObserveOpen = func(string) { opens.Add(1) }
	empty, err := f.c.StandingKaggleCPUState(ctx, request.ServiceID)
	if err != nil || empty.LatestOrdinal != 0 || empty.LatestOwnerID != "" {
		t.Fatal("fresh standing state was not empty", empty, err)
	}
	first, err := f.c.IssueStandingKaggleCPU(ctx, cfg, request)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := f.c.FiniteBundle(ctx, first.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	original := bundle.Bundle.Members[0].Work.Assignment
	standingCPUWaitUntil(t, original.StopNewUnitsAt.Add(time.Millisecond))
	request.Ordinal = 2
	second, err := f.c.IssueStandingKaggleCPU(ctx, cfg, request)
	if err != nil {
		t.Fatal(err)
	}
	next, err := f.c.FiniteBundle(ctx, second.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	later := next.Bundle.Members[0].Work.Assignment
	if first.ID == second.ID || first.BundleID == second.BundleID || !later.StopNewUnitsAt.After(original.StopNewUnitsAt) || !later.TerminateAt.After(original.TerminateAt) || !later.HandoffDeadline.After(original.HandoffDeadline) {
		t.Fatal("new batch renewed or reused the old finite authority")
	}
	retained, err := f.c.FiniteBundle(ctx, first.BundleID)
	if err != nil || !bytes.Equal(encoded(bundle), encoded(retained)) {
		t.Fatal("old issued windows changed", err)
	}
	state, err := f.c.StandingKaggleCPUState(ctx, request.ServiceID)
	if err != nil || state.LatestOrdinal != 2 || state.LatestOwnerID != second.ID || state.ConfigurationDigest != request.ConfigurationDigest {
		t.Fatal("indexed latest standing owner lost", state, err)
	}
	for ordinal, owner := range []ManagedSession{first, second} {
		provenance, err := f.c.StandingKaggleCPUOwner(ctx, owner.ID)
		if err != nil || provenance.ServiceID != request.ServiceID || provenance.Ordinal != int64(ordinal+1) || provenance.ConfigurationDigest != request.ConfigurationDigest {
			t.Fatal("original owner provenance lost", provenance, err)
		}
		var public map[string]json.RawMessage
		if err = json.Unmarshal(encoded(owner), &public); err != nil {
			t.Fatal(err)
		}
		for name := range public {
			if strings.HasPrefix(name, "standing") {
				t.Fatal("private provenance changed public owner JSON")
			}
		}
	}
	var queryID, parent, unused int
	var detail string
	if err = f.c.db.QueryRow(`EXPLAIN QUERY PLAN SELECT standing_ordinal,id,standing_config_digest FROM managed_sessions WHERE standing_service=? AND standing_service!='' ORDER BY standing_ordinal DESC LIMIT 1`, request.ServiceID).Scan(&queryID, &parent, &unused, &detail); err != nil || !strings.Contains(detail, "managed_standing_ordinal") {
		t.Fatal("latest standing lookup lost its indexed bound", detail, err)
	}
	if opens.Load() != 0 || standingCPUCacheCount(t, f.c) != 2 {
		t.Fatal("standing sealing opened payloads or did not cache exactly two seals", opens.Load())
	}
}
func TestStandingCPUWaitsConsumeNoOrdinalAndFreezeApproval(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	r := standingCPURequest()
	cfg := ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}
	if _, err := f.c.IssueStandingKaggleCPU(ctx, cfg, r); err != ErrFiniteUnavailable {
		t.Fatal("empty global ready pool was not a wait", err)
	}
	state, err := f.c.StandingKaggleCPUState(ctx, r.ServiceID)
	if err != nil || state.LatestOrdinal != 0 || standingCPUCacheCount(t, f.c) != 0 || ingressCount(t, f.c, "managed_sessions") != 0 {
		t.Fatal("empty selection consumed standing authority", state, err)
	}
	fcSubmit(t, f.c, "standing-capacity", nil)
	first, err := f.c.IssueStandingKaggleCPU(ctx, cfg, r)
	if err != nil {
		t.Fatal(err)
	}
	r.Ordinal = 2
	if _, err = f.c.IssueStandingKaggleCPU(ctx, cfg, r); err != ErrManagedUnavailable {
		t.Fatal("held external capacity was not respected", err)
	}
	state, err = f.c.StandingKaggleCPUState(ctx, r.ServiceID)
	if err != nil || state.LatestOrdinal != 1 || state.LatestOwnerID != first.ID || standingCPUCacheCount(t, f.c) != 1 {
		t.Fatal("capacity wait consumed next ordinal", state, err)
	}
	cfg.MaxSessions = 2 // Existing current admission approval, not stable request identity.
	for _, change := range []string{"template", "duration", "members", "workers", "cutoff", "cap", "skip"} {
		t.Run(change, func(t *testing.T) {
			changed := r
			approval := cfg
			switch change {
			case "template":
				changed.ConfigurationDigest = contracts.Hash([]byte("changed template"))
			case "duration":
				changed.StopAfterMillis++
			case "members":
				changed.MemberLimit++
			case "workers":
				approval.WorkersPerSession++
			case "cutoff":
				future := time.Now().Add(time.Hour)
				changed.DispatchUntil = &future
			case "cap":
				cap := int64(8)
				changed.MaxSealedBatches = &cap
			case "skip":
				changed.Ordinal = 3
			}
			if _, err := f.c.IssueStandingKaggleCPU(ctx, approval, changed); !errors.Is(err, ErrFiniteInvalid) {
				t.Fatal("changed approval or skipped ordinal accepted", err)
			}
			if standingCPUCacheCount(t, f.c) != 1 {
				t.Fatal("rejected approval cached a new seal")
			}
		})
	}
	second, err := f.c.IssueStandingKaggleCPU(ctx, cfg, r)
	if err != nil || second.ID == first.ID {
		t.Fatal("current larger MaxSessions could not issue the unchanged next approval", err)
	}
	// Cache replay rejects a changed same-ordinal body before any fresh lookup.
	r.ConfigurationDigest = contracts.Hash([]byte("different cached body"))
	if _, err = f.c.IssueStandingKaggleCPU(ctx, cfg, r); err == nil {
		t.Fatal("cached ordinal accepted a changed body")
	}
}
func TestStandingCPUCachedSealSurvivesCutoffRestartAndLostReply(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	fcSubmit(t, f.c, "standing-cached", nil)
	r := standingCPURequest()
	cutoff := time.Now().UTC().Add(500 * time.Millisecond)
	r.DispatchUntil = &cutoff
	cfg := ManagedConfig{MaxSessions: 2, WorkersPerSession: 1}
	lost := errors.New("synthetic committed seal reply lost")
	f.c.testCommitBoundary = func(operation string, committed bool) error {
		if operation == "request" && committed {
			return lost
		}
		return nil
	}
	if _, err := f.c.IssueStandingKaggleCPU(ctx, cfg, r); err != lost {
		t.Fatal("lost postcommit reply was hidden", err)
	}
	f.c.testCommitBoundary = nil
	state, err := f.c.StandingKaggleCPUState(ctx, r.ServiceID)
	if err != nil || state.LatestOrdinal != 1 {
		t.Fatal("committed ordinal missing after lost reply", err)
	}
	first, err := f.c.ManagedSession(ctx, state.LatestOwnerID)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := f.c.FiniteBundle(ctx, first.BundleID)
	if err != nil {
		t.Fatal(err)
	}
	if !bundle.Bundle.Members[0].Work.Assignment.StopNewUnitsAt.After(cutoff) {
		t.Fatal("dispatch cutoff incorrectly shortened issued finite lifetime")
	}
	standingCPUWaitUntil(t, bundle.Bundle.Members[0].Work.Assignment.StopNewUnitsAt.Add(time.Millisecond))
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// Do not restore instance-local runtime/profile approval: cache still comes first.
	replay, err := c.IssueStandingKaggleCPU(ctx, cfg, r)
	if err != nil || !bytes.Equal(encoded(first), encoded(replay)) || standingCPUCacheCount(t, c) != 1 {
		t.Fatal("restart/expiry rebased or lost original cached seal", err)
	}
	r.Ordinal = 2
	if _, err = c.IssueStandingKaggleCPU(ctx, cfg, r); err != ErrStandingCPUComplete {
		t.Fatal("elapsed original dispatch cutoff admitted a new seal", err)
	}
}
func TestStandingCPUOptionalCapAndUnlimitedDefault(t *testing.T) {
	for _, capped := range []bool{false, true} {
		t.Run(map[bool]string{false: "no-default-cap", true: "explicit-one-seal"}[capped], func(t *testing.T) {
			f := fcNew(t)
			ctx := context.Background()
			fcSubmit(t, f.c, "standing-cap-first", nil)
			fcSubmit(t, f.c, "standing-cap-second", nil)
			r := standingCPURequest()
			if capped {
				cap := int64(1)
				r.MaxSealedBatches = &cap
			}
			cfg := ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}
			for ordinal := int64(1); ordinal <= 3; ordinal++ {
				r.Ordinal = ordinal
				_, err := f.c.IssueStandingKaggleCPU(ctx, cfg, r)
				if capped && ordinal == 2 {
					if err != ErrStandingCPUComplete {
						t.Fatal("explicit committed-seal cap ignored", err)
					}
					break
				}
				if err != nil {
					t.Fatal("absent lifetime cap unexpectedly limited seals", ordinal, err)
				}
			}
			state, err := f.c.StandingKaggleCPUState(ctx, r.ServiceID)
			want := int64(3)
			if capped {
				want = 1
			}
			if err != nil || state.LatestOrdinal != want {
				t.Fatal("cumulative seal cap advanced the wrong ordinal", state, err)
			}
		})
	}
}
func TestStandingCPUSealFailureRollsBackAllProvenance(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	fcSubmit(t, f.c, "standing-rollback", nil)
	cfg := ManagedConfig{MaxSessions: 2, WorkersPerSession: 1}
	request := standingCPURequest()
	failure := errors.New("synthetic precommit failure")
	f.c.testCommitBoundary = func(operation string, committed bool) error {
		if operation == "request" && !committed {
			return failure
		}
		return nil
	}
	if _, err := f.c.IssueStandingKaggleCPU(ctx, cfg, request); err != failure {
		t.Fatal("precommit SQL failure was not loud", err)
	}
	f.c.testCommitBoundary = nil
	state, err := f.c.StandingKaggleCPUState(ctx, request.ServiceID)
	if err != nil || state.LatestOrdinal != 0 || standingCPUCacheCount(t, f.c) != 0 || ingressCount(t, f.c, "managed_sessions") != 0 || ingressCount(t, f.c, "finite_exports") != 0 || ingressCount(t, f.c, "assignments") != 0 || ingressCount(t, f.c, "owners") != 0 {
		t.Fatal("failed atomic seal left authority/provenance/cache", state, err)
	}
	if _, err = f.c.IssueStandingKaggleCPU(ctx, cfg, request); err != nil {
		t.Fatal("same unconsumed ordinal could not retry after rollback", err)
	}
}

func TestStandingCPULegacySchemaAndOrdinaryOwnerStayUnchanged(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	fcSubmit(t, f.c, "standing-legacy", nil)
	owner, bundle := fcPlan(t, f)
	if err := f.c.Close(); err != nil {
		t.Fatal(err)
	}
	database, err := sql.Open("sqlite", filepath.Join(f.cfg.Root, "metadata.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	// Recreate the exact pre-feature column set in this owned test root only.
	for _, statement := range []string{"DROP INDEX managed_standing_due", "DROP INDEX managed_standing_observe_due", "DROP INDEX managed_standing_ordinal", "ALTER TABLE managed_sessions DROP COLUMN terminal_status", "ALTER TABLE managed_sessions DROP COLUMN terminal_observed_at", "ALTER TABLE managed_sessions DROP COLUMN collection_page", "ALTER TABLE managed_sessions DROP COLUMN notebook_failure_reason", "ALTER TABLE managed_sessions DROP COLUMN standing_service", "ALTER TABLE managed_sessions DROP COLUMN standing_ordinal", "ALTER TABLE managed_sessions DROP COLUMN standing_config_digest", "ALTER TABLE managed_sessions DROP COLUMN standing_approval_digest"} {
		if _, err = database.Exec(statement); err != nil {
			database.Close()
			t.Fatal(err)
		}
	}
	if err = database.Close(); err != nil {
		t.Fatal(err)
	}
	var opens atomic.Int64
	cfg := f.cfg
	cfg.testArtifactOpen = func(string) { opens.Add(1) }
	c, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	provenance, err := c.StandingKaggleCPUOwner(ctx, owner.ID)
	if err != nil || provenance != (StandingCPUProvenance{}) {
		t.Fatal("ordinary owner acquired standing authority", provenance, err)
	}
	recovered, err := c.ManagedSession(ctx, owner.ID)
	if err != nil || !bytes.Equal(encoded(owner), encoded(recovered)) {
		t.Fatal("private schema migration changed ordinary public owner", err)
	}
	replay, err := c.CreateKaggleCPUSession(ctx, ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, f.request)
	if err != nil || !bytes.Equal(encoded(owner), encoded(replay)) {
		t.Fatal("absolute request cache changed under shared sealer refactor", err)
	}
	original, err := c.FiniteBundle(ctx, owner.BundleID)
	if err != nil || !bytes.Equal(encoded(bundle), encoded(original)) || opens.Load() != 0 {
		t.Fatal("migration touched sealed authority or artifact payloads", err, opens.Load())
	}
}

func TestStandingCPUSetupPreflightIsReadOnlyAndHardBeforeCapacity(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	r := standingCPURequest()
	cfg := ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}
	var opens atomic.Int64
	f.c.store.TestObserveOpen = func(string) { opens.Add(1) }
	if err := f.c.ValidateStandingKaggleCPUPlanSetup(ctx, cfg, r, f.runtime.Executable, 1<<20); err != nil {
		t.Fatal("empty ready pool incorrectly blocked static preflight", err)
	}
	if standingCPUCacheCount(t, f.c) != 0 || ingressCount(t, f.c, "managed_sessions") != 0 || ingressCount(t, f.c, "assignments") != 0 {
		t.Fatal("static preflight issued standing authority")
	}
	fcSubmit(t, f.c, "standing-preflight", nil)
	if _, err := f.c.IssueStandingKaggleCPU(ctx, cfg, r); err != nil {
		t.Fatal(err)
	}
	r.Ordinal = 2
	if err := f.c.ValidateStandingKaggleCPUPlanSetup(ctx, cfg, r, f.runtime.Executable, 1<<20); err != nil {
		t.Fatal("held capacity incorrectly blocked metadata preflight", err)
	}
	for _, mode := range []string{"catalog", "small-budget", "baseline-budget", "cfg", "members", "horizon", "template", "approval"} {
		t.Run(mode, func(t *testing.T) {
			request, managed, artifact, budget := r, cfg, f.runtime.Executable, int64(1<<20)
			switch mode {
			case "catalog":
				artifact.Digest = contracts.Hash([]byte("unknown protected catalog artifact"))
			case "small-budget":
				budget = 1
			case "baseline-budget":
				budget = 64 << 20
			case "cfg":
				managed.WorkersPerSession = 0
			case "members":
				request.MemberLimit = 5
			case "horizon":
				request.HandoffAfterMillis = 3600001
			case "template":
				request.ConfigurationDigest = contracts.Hash([]byte("changed standing template"))
			case "approval":
				request.StopAfterMillis++
			}
			if err := f.c.ValidateStandingKaggleCPUPlanSetup(ctx, managed, request, artifact, budget); err == nil {
				t.Fatal("hard static constraint hidden by held capacity", mode)
			}
		})
	}
	if standingCPUCacheCount(t, f.c) != 1 || ingressCount(t, f.c, "managed_sessions") != 1 || opens.Load() != 0 {
		t.Fatal("preflight performed a payload open or changed durable issuance")
	}
}

func TestStandingCPUCompletedSetupDoesNotRevokeOldOwners(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	fcSubmit(t, f.c, "standing-completed-setup", nil)
	r := standingCPURequest()
	cap := int64(1)
	r.MaxSealedBatches = &cap
	cfg := ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}
	owner, err := f.c.IssueStandingKaggleCPU(ctx, cfg, r)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	c, err := Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	next := r
	next.Ordinal = 2
	// No instance-local fresh planning permission is restored. Complete standing
	// authority idles only the issuer; its existing owner still resumes unchanged.
	if err = c.ValidateStandingKaggleCPUPlanSetup(ctx, cfg, next, f.runtime.Executable, 1<<20); err != ErrStandingCPUComplete {
		t.Fatal("complete approval blocked recovery or admitted a new seal", err)
	}
	current, err := c.ManagedSession(ctx, owner.ID)
	if err != nil || !bytes.Equal(encoded(owner), encoded(current)) {
		t.Fatal("static completion changed issued owner rights", err)
	}
	if replay, err := c.IssueStandingKaggleCPU(ctx, cfg, r); err != nil || replay.ID != owner.ID {
		t.Fatal("completed setup revoked original cached ordinal", err)
	}
}

func TestStandingCPURejectsInvalidAuthorityWithoutEffects(t *testing.T) {
	f := fcNew(t)
	ctx := context.Background()
	cfg := ManagedConfig{MaxSessions: 2, WorkersPerSession: 1}
	for _, change := range []string{"schema", "service", "ordinal", "digest", "members", "zero-duration", "order", "overflow", "zero-cap", "zero-cutoff"} {
		t.Run(change, func(t *testing.T) {
			r := standingCPURequest()
			switch change {
			case "schema":
				r.SchemaVersion = 2
			case "service":
				r.ServiceID = "bad\nservice"
			case "ordinal":
				r.Ordinal = 0
			case "digest":
				r.ConfigurationDigest = "not-a-digest"
			case "members":
				r.MemberLimit = 0
			case "zero-duration":
				r.StopAfterMillis = 0
			case "order":
				r.TerminateAfterMillis = r.HandoffAfterMillis
			case "overflow":
				r.HandoffAfterMillis = math.MaxInt64
			case "zero-cap":
				zero := int64(0)
				r.MaxSealedBatches = &zero
			case "zero-cutoff":
				zero := time.Time{}
				r.DispatchUntil = &zero
			}
			if _, err := f.c.IssueStandingKaggleCPU(ctx, cfg, r); err == nil {
				t.Fatal("invalid standing authority accepted")
			}
		})
	}
	if standingCPUCacheCount(t, f.c) != 0 || ingressCount(t, f.c, "managed_sessions") != 0 {
		t.Fatal("invalid authority changed the managed owner store")
	}
	if _, err := f.c.StandingKaggleCPUOwner(ctx, "missing"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("unknown owner provenance fabricated", err)
	}
}
