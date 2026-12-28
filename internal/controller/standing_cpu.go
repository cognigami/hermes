package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"hermes/internal/contracts"
)

// ErrStandingCPUComplete means the explicit cutoff or optional seal cap admits
// no new seals. It does not revoke any already issued finite execution rights.
var ErrStandingCPUComplete = errors.New("standing CPU approval admits no further seals")

// These are private Go metadata views, not additions to public ManagedSession
// JSON or a second standing-service authority/head table.
type StandingCPUState struct {
	LatestOrdinal       int64
	LatestOwnerID       string
	ConfigurationDigest string
}
type StandingCPUProvenance struct {
	ServiceID           string
	Ordinal             int64
	ConfigurationDigest string
}

func validStandingCPUService(service string) bool {
	return service != "" && len(service) <= 256 && !strings.ContainsAny(service, "\x00\r\n")
}
func (c *Controller) StandingKaggleCPUState(ctx context.Context, serviceID string) (StandingCPUState, error) {
	var state StandingCPUState
	if !validStandingCPUService(serviceID) {
		return state, errors.New("bounded standing CPU service identity required")
	}
	err := c.db.QueryRowContext(ctx, `SELECT standing_ordinal,id,standing_config_digest FROM managed_sessions WHERE standing_service=? AND standing_service!='' ORDER BY standing_ordinal DESC LIMIT 1`, serviceID).Scan(&state.LatestOrdinal, &state.LatestOwnerID, &state.ConfigurationDigest)
	if errors.Is(err, sql.ErrNoRows) {
		return state, nil
	}
	return state, err
}
func (c *Controller) StandingKaggleCPUOwner(ctx context.Context, ownerID string) (StandingCPUProvenance, error) {
	var provenance StandingCPUProvenance
	if ownerID == "" || len(ownerID) > 256 || strings.ContainsAny(ownerID, "\x00\r\n") {
		return provenance, errors.New("bounded managed owner identity required")
	}
	err := c.db.QueryRowContext(ctx, `SELECT standing_service,standing_ordinal,standing_config_digest FROM managed_sessions WHERE id=?`, ownerID).Scan(&provenance.ServiceID, &provenance.Ordinal, &provenance.ConfigurationDigest)
	return provenance, err
}

func standingCPURequestKey(r contracts.StandingCPUPlanRequest) string {
	return fmt.Sprintf("standing-cpu-%s-%d", contracts.Hash([]byte(r.ServiceID)), r.Ordinal)
}
func standingCPUFiniteRequest(r contracts.StandingCPUPlanRequest, now time.Time) KaggleCPUPlanRequest {
	key := standingCPURequestKey(r)
	request := KaggleCPUPlanRequest{SchemaVersion: contracts.Version, RequestID: key, BundleID: "standing-bundle-" + key, MemberLimit: r.MemberLimit}
	if !r.ExecutionClocksOmitted() {
		request.StopNewUnitsAt = now.Add(time.Duration(r.StopAfterMillis) * time.Millisecond)
		request.TerminateAt = now.Add(time.Duration(r.TerminateAfterMillis) * time.Millisecond)
		request.HandoffDeadline = now.Add(time.Duration(r.HandoffAfterMillis) * time.Millisecond)
	}
	return request
}
func standingCPUApprovalDigest(cfg ManagedConfig, r contracts.StandingCPUPlanRequest) (string, error) {
	r.Ordinal = 0 // Ordinal is not permission to change the standing approval.
	return contracts.Digest(struct {
		Request           contracts.StandingCPUPlanRequest
		WorkersPerSession int
	}{r, cfg.WorkersPerSession})
}
func validateStandingCPUSequence(tx *sql.Tx, r contracts.StandingCPUPlanRequest, approvalDigest string) error {
	var latest int64
	var configuration, approved string
	err := tx.QueryRow(`SELECT standing_ordinal,standing_config_digest,standing_approval_digest FROM managed_sessions WHERE standing_service=? AND standing_service!='' ORDER BY standing_ordinal DESC LIMIT 1`, r.ServiceID).Scan(&latest, &configuration, &approved)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if latest != r.Ordinal-1 {
		return fmt.Errorf("%w: standing CPU ordinal must follow original latest seal", ErrFiniteInvalid)
	}
	if latest > 0 && (configuration != r.ConfigurationDigest || approved != approvalDigest) {
		return fmt.Errorf("%w: standing CPU configuration or approval changed", ErrFiniteInvalid)
	}
	return nil
}
func standingCPUComplete(r contracts.StandingCPUPlanRequest, now time.Time) bool {
	return r.DispatchUntil != nil && !now.Before(*r.DispatchUntil) || r.MaxSealedBatches != nil && r.Ordinal > *r.MaxSealedBatches
}

// ValidateStandingKaggleCPUPlanSetup reads approval/catalog metadata only. The
// prospective windows are never issued or persisted. Completed standing
// authority needs no fresh plan permission: old owners retain their own rights.
func (c *Controller) ValidateStandingKaggleCPUPlanSetup(ctx context.Context, cfg ManagedConfig, r contracts.StandingCPUPlanRequest, agent contracts.Artifact, deploymentBudgetBytes int64) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	if err := r.Validate(); err != nil {
		return err
	}
	approval, err := standingCPUApprovalDigest(cfg, r)
	if err != nil {
		return err
	}
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	err = validateStandingCPUSequence(tx, r, approval)
	rollback := tx.Rollback()
	if err != nil || rollback != nil {
		return errors.Join(err, rollback)
	}
	now := time.Now().UTC()
	if standingCPUComplete(r, now) {
		return ErrStandingCPUComplete
	}
	return c.ValidateKaggleCPUPlanSetup(ctx, cfg, standingCPUFiniteRequest(r, now), agent, deploymentBudgetBytes)
}

// IssueStandingKaggleCPU seals exactly one ordinal using the existing finite
// planner, owner record and request cache. New windows are constructed ONLY on
// a cache miss inside the same transaction that reserves the original members.
// Empty-ready/capacity failures consume no ordinal, window or request outcome.
func (c *Controller) IssueStandingKaggleCPU(ctx context.Context, cfg ManagedConfig, r contracts.StandingCPUPlanRequest) (ManagedSession, error) {
	var empty ManagedSession
	// Freeze optional scalar authority before hashing and entering the callback.
	if r.DispatchUntil != nil {
		value := *r.DispatchUntil
		r.DispatchUntil = &value
	}
	if r.MaxSealedBatches != nil {
		value := *r.MaxSealedBatches
		r.MaxSealedBatches = &value
	}
	if err := cfg.Validate(); err != nil {
		return empty, err
	}
	if err := r.Validate(); err != nil {
		return empty, err
	}
	input := struct {
		Request           contracts.StandingCPUPlanRequest
		WorkersPerSession int
	}{r, cfg.WorkersPerSession}
	approvalDigest, err := standingCPUApprovalDigest(cfg, r)
	if err != nil {
		return empty, err
	}
	key := standingCPURequestKey(r)
	c.managedMu.Lock()
	defer c.managedMu.Unlock()
	body, err := c.mutate(ctx, "managed-standing-kaggle-cpu4", key, input, func(tx *sql.Tx) (any, error) {
		if err := validateStandingCPUSequence(tx, r, approvalDigest); err != nil {
			return nil, err
		}
		now := time.Now().UTC()
		if standingCPUComplete(r, now) {
			return nil, ErrStandingCPUComplete
		}
		request := standingCPUFiniteRequest(r, now)
		if err := request.Validate(); err != nil {
			return nil, err
		}
		owner, err := c.createStandingKaggleCPUSessionTx(tx, cfg, request, now, ordinaryRetryStandingContext{r.ServiceID, r.ConfigurationDigest})
		if err != nil {
			return nil, err
		}
		if _, err = tx.Exec(`UPDATE managed_sessions SET standing_service=?,standing_ordinal=?,standing_config_digest=?,standing_approval_digest=? WHERE id=?`, r.ServiceID, r.Ordinal, r.ConfigurationDigest, approvalDigest, owner.ID); err != nil {
			return nil, err
		}
		return owner, nil
	})
	if err != nil {
		return empty, err
	}
	var owner ManagedSession
	err = contracts.Decode(bytes.NewReader(body), &owner)
	return owner, err
}
