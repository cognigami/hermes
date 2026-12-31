package controller

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

func TestBoundaryWorkerAllowedUsesControllerConfiguration(t *testing.T) {
	c, _ := ingressFixture(t)
	for _, worker := range []string{"local", "foreign", "worker:local", "", "LOCAL"} {
		if got := c.WorkerAllowed(worker); got != (worker == "local") {
			t.Fatal("worker admission did not use the exact configured ID", worker, got)
		}
	}
	if ingressCount(t, c, "requests") != 0 || ingressCount(t, c, "host_observations") != 0 {
		t.Fatal("worker admission query changed controller state")
	}
}

func TestBoundaryWorkflowStatusProjectsServerApprovalOnly(t *testing.T) {
	c, _ := ingressFixture(t)
	ctx := context.Background()
	if err := c.InstallWorkflows(ctx); err != nil {
		t.Fatal(err)
	}
	initial := oneSubmission("boundary-workflow")
	approval := WorkflowAdapterConfig{Contract: "boundary-workflow", RuntimeDigest: contracts.Hash([]byte("inert fixture adapter; never executed"))}
	request := contracts.WorkflowRegistration{SchemaVersion: 1, RequestID: "boundary-workflow-register", WorkflowID: "boundary-workflow", Contract: approval.Contract, RuntimeDigest: approval.RuntimeDigest, Settings: workflowArtifact(t, c, []byte(`{}`)), Initial: initial, DecisionUnit: initial.Units[0].UnitID, DecisionPath: "decision.json"}
	if _, err := c.RegisterWorkflow(ctx, request, approval); err != nil {
		t.Fatal(err)
	}
	var before []byte
	if err := c.db.QueryRow("SELECT outcome FROM requests WHERE principal='operator' AND id=?", request.RequestID).Scan(&before); err != nil {
		t.Fatal(err)
	}
	without, err := c.WorkflowStatusForServer(ctx, request.WorkflowID, false)
	if err != nil || !strings.HasPrefix(without.Reason, "workflow adapter unavailable: no server approval") {
		t.Fatal("unapproved server lost its projected waiting reason", without, err)
	}
	with, err := c.WorkflowStatusForServer(ctx, request.WorkflowID, true)
	if err != nil || with.Reason == "" || strings.Contains(with.Reason, "no server approval") {
		t.Fatal("approved server acquired an unavailable-adapter reason", with, err)
	}
	ordinary, err := c.WorkflowStatus(ctx, request.WorkflowID)
	if err != nil || ordinary.Reason != with.Reason {
		t.Fatal("ordinary workflow status changed its approval-independent contract", ordinary, err)
	}
	tx, err := c.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	recorded, err := workflowStatus(tx, request.WorkflowID)
	_ = tx.Rollback()
	if err != nil || recorded.Reason != "" {
		t.Fatal("server read projection persisted its reason", recorded, err)
	}
	var after []byte
	if err := c.db.QueryRow("SELECT outcome FROM requests WHERE principal='operator' AND id=?", request.RequestID).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) || ingressCount(t, c, "requests") != 1 || ingressCount(t, c, "workflow_intents") != 0 {
		t.Fatal("server read projection changed request history or continuation intent")
	}
	if _, err := c.WorkflowStatusForServer(ctx, "missing", false); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("missing workflow lost its original cause", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.WorkflowStatusForServer(canceled, request.WorkflowID, true); !errors.Is(err, context.Canceled) {
		t.Fatal("workflow status lost caller cancellation", err)
	}
}

func boundaryMemoryMissingBundle(t *testing.T, c *Controller, owner ManagedSession) {
	t.Helper()
	// Keep the owner row and original prepared/input identities, but make its
	// required finite-bundle projection dependency absent in this isolated fixture.
	owner.BundleID = "absent-memory-projection-bundle"
	if _, err := c.db.Exec("UPDATE managed_sessions SET manifest=? WHERE id=?", encoded(owner), owner.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ManagedSession(context.Background(), owner.ID); err != nil {
		t.Fatal("fixture lost the owner rather than its projection dependency", err)
	}
}

func boundaryAssertMemoryError(t *testing.T, err error, stage ManagedMemoryStatusStage, cause error, message string) {
	t.Helper()
	var failure *ManagedMemoryStatusError
	if !errors.As(err, &failure) || failure.Stage != stage || !errors.Is(err, cause) || err.Error() != message {
		t.Fatal("managed memory failure lost its stage, safe message or original cause", err, "want stage", stage, "cause", cause)
	}
}

func TestBoundaryManagedMemoryStatusPreservesFailureStages(t *testing.T) {
	t.Run("missing-owner", func(t *testing.T) {
		c, _ := ingressFixture(t)
		_, err := c.ManagedMemoryStatus(context.Background(), "missing-owner")
		boundaryAssertMemoryError(t, err, ManagedMemoryOwnerLoad, sql.ErrNoRows, "managed session metadata unavailable")
	})
	t.Run("canceled-owner-load", func(t *testing.T) {
		c, _ := ingressFixture(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := c.ManagedMemoryStatus(ctx, "missing-owner")
		boundaryAssertMemoryError(t, err, ManagedMemoryOwnerLoad, context.Canceled, "managed session metadata unavailable")
	})
	t.Run("missing-projection-dependency", func(t *testing.T) {
		f, owner, _, _ := memoryCollectionFixture(t, 1)
		boundaryMemoryMissingBundle(t, f.c, owner)
		_, err := f.c.ManagedMemoryStatus(context.Background(), owner.ID)
		boundaryAssertMemoryError(t, err, ManagedMemoryProjection, sql.ErrNoRows, "managed memory metadata unavailable")
	})
	t.Run("optional-diagnostic-absence", func(t *testing.T) {
		f, owner, _, _ := memoryCollectionFixture(t, 1)
		requests := ingressCount(t, f.c, "requests")
		status, err := f.c.ManagedMemoryStatus(context.Background(), owner.ID)
		if err != nil || status.Validate(owner.ID) != nil || status.Status != "not_collected" || status.Document != nil {
			t.Fatal("optional diagnostic absence became a projection failure", status, err)
		}
		if ingressCount(t, f.c, "managed_memory_diagnostics") != 0 || ingressCount(t, f.c, "requests") != requests {
			t.Fatal("optional diagnostic read created observation or request history")
		}
	})
}

func TestBoundaryLifetimeCanceledObservesExistingLifetime(t *testing.T) {
	c, _ := ingressFixture(t)
	if c.LifetimeCanceled() {
		t.Fatal("open controller lifetime already canceled")
	}
	// Closing gates new transfers before Close cancels the existing lifetime.
	// The observation must preserve that exact distinction.
	c.transferMu.Lock()
	c.closing = true
	c.transferMu.Unlock()
	if c.LifetimeCanceled() {
		t.Fatal("lifetime observation substituted the earlier closing gate")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if !c.LifetimeCanceled() {
		t.Fatal("closed controller lifetime was not observed")
	}
}
