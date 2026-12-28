package controller

import (
	"database/sql"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
)

// This target is a capability requirement context, never a WorkerRegistration.
// Native callers populate it from actual registration; CPU4 callers from the
// explicit sealed provisioned profile (hard enforcement remains unknown).
type admissionTarget struct{ GOOS, GOARCH, HardTreeMemory string }
type fixedCPUAdmission struct {
	Session               contracts.KaggleCPUSession
	Budget                contracts.HostBudget
	MaxUnitsPerAssignment int
	// Only a fresh approved standing seal supplies target context. Source
	// approval is checked separately, and may name a different old service.
	Standing              ordinaryRetryStandingContext
	MembersReserved       int
	SealedIsolated        bool
}

func (a *fixedCPUAdmission) target() admissionTarget {
	return admissionTarget{"linux", a.Session.Profile.GOARCH, "unknown"}
}

func fixedCPUDecode(body []byte) (*fixedCPUAdmission, error) {
	var envelope contracts.FiniteBundleEnvelope
	if e := json.Unmarshal(body, &envelope); e != nil {
		return nil, e
	}
	// Immutable controller metadata was fully validated at sealing. Later budget
	// lookups do not rehash packages or accepted payloads.
	if envelope.Bundle.KaggleCPU == nil || len(envelope.Bundle.Members) == 0 || envelope.Bundle.Members[0].Work.Budget == nil {
		return nil, errors.New("fixed authority metadata missing")
	}
	return &fixedCPUAdmission{Session: *envelope.Bundle.KaggleCPU, Budget: *envelope.Bundle.Members[0].Work.Budget}, nil
}
func fixedCPUForAssignment(tx *sql.Tx, id string) (*fixedCPUAdmission, error) {
	var body []byte
	e := tx.QueryRow(`SELECT e.manifest FROM finite_exports e JOIN finite_members m ON m.export_revision=e.revision WHERE m.assignment_id=? AND e.admission_kind='kaggle_cpu4'`, id).Scan(&body)
	if errors.Is(e, sql.ErrNoRows) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	return fixedCPUDecode(body)
}
func fixedCPUKnownWorker(tx *sql.Tx, worker string) (bool, error) {
	var n int
	e := tx.QueryRow("SELECT count(*) FROM finite_exports WHERE worker_id=? AND admission_kind='kaggle_cpu4' AND digest IS NOT NULL", worker).Scan(&n)
	return n > 0, e
}
func fixedCPUForHost(tx *sql.Tx, host string) (*fixedCPUAdmission, error) {
	// Group IDs derive from the real managed owner. A prefix/suffix alone never
	// grants authority: exact durable owner and sealed bundle are required.
	const suffix = "-host"
	if len(host) <= len(suffix) || host[len(host)-len(suffix):] != suffix {
		return nil, nil
	}
	owner := host[:len(host)-len(suffix)]
	var body []byte
	e := tx.QueryRow(`SELECT e.manifest FROM managed_sessions s JOIN finite_exports e ON e.digest=s.bundle_digest WHERE s.id=? AND s.provider_kind='kaggle_cpu4_planned' AND e.admission_kind='kaggle_cpu4'`, owner).Scan(&body)
	if errors.Is(e, sql.ErrNoRows) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	authority, e := fixedCPUDecode(body)
	if e != nil {
		return nil, e
	}
	if authority.Budget.Approval.HostID != host {
		return nil, nil
	}
	return authority, nil
}
func (c *Controller) fixedCPUResourceStatus(tx *sql.Tx, host string) (ResourceHostStatus, bool, error) {
	result := ResourceHostStatus{SchemaVersion: contracts.Version}
	authority, e := fixedCPUForHost(tx, host)
	if e != nil || authority == nil {
		return result, false, e
	}
	budget := authority.Budget
	p, e := c.policyAt(tx, budget.PolicyRevision)
	if e != nil {
		return result, true, e
	}
	result.PolicyRevision = budget.PolicyRevision
	result.Approval = budget.Approval
	result.KaggleCPU = &authority.Session
	result.KnownReserved, result.EffectiveLimit, e = c.hostUsageForCapacity(tx, p, budget.Approval, 0, &authority.Session.Profile.Capacity)
	result.CapacityKnown = e == nil
	return result, true, e
}
