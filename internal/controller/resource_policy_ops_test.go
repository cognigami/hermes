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

func nextResourcePolicyRequest(t *testing.T, c *Controller, id string) contracts.PolicyRequest {
	t.Helper()
	policy, err := c.ResourcePolicy(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	previous := policy.Revision
	policy.Revision++
	return contracts.PolicyRequest{SchemaVersion: 1, RequestID: id, ExpectedRevision: previous, Policy: policy}
}

func TestResourcePolicyReadReturnsIndependentSnapshot(t *testing.T) {
	c, cfg := ingressFixture(t)
	policy, err := c.ResourcePolicy(context.Background())
	if err != nil || !bytes.Equal(encoded(policy), encoded(cfg.ResourcePolicy)) {
		t.Fatal("initial policy differs from approval", err)
	}
	policy.Hosts[0].Limits.CPUMilli++
	policy.Profiles[0].Allocation.Resources.MemoryBytes++
	current, err := c.ResourcePolicy(context.Background())
	if err != nil || !bytes.Equal(encoded(current), encoded(cfg.ResourcePolicy)) {
		t.Fatal("read caller changed the cached policy", err)
	}
	if ingressCount(t, c, "requests") != 0 || ingressCount(t, c, "resource_policies") != 1 {
		t.Fatal("policy inspection created mutation history")
	}
}

func TestResourcePolicyOperationsReplayAndPersistence(t *testing.T) {
	c, cfg := ingressFixture(t)
	ctx := context.Background()
	legacy := nextResourcePolicyRequest(t, c, "legacy-policy")
	// Reproduce the former HTTP composition to retain its principal, digest and
	// stored ACK. The new operation must replay it without fresh revision checks.
	original, err := c.mutate(ctx, "operator", legacy.RequestID, legacy, func(tx *sql.Tx) (any, error) {
		return c.updateResourcePolicy(tx, legacy)
	})
	if err != nil {
		t.Fatal(err)
	}
	want := contracts.Acknowledgment{SchemaVersion: 1, Received: true}
	ack, err := c.UpdateResourcePolicy(ctx, legacy)
	if err != nil || ack != want || !bytes.Equal(encoded(ack), original) {
		t.Fatal("legacy replay changed its acknowledgment", err)
	}
	next := nextResourcePolicyRequest(t, c, "next-policy")
	if ack, err = c.UpdateResourcePolicy(ctx, next); err != nil || ack != want {
		t.Fatal("direct policy update failed", err)
	}
	if ack, err = c.UpdateResourcePolicy(ctx, legacy); err != nil || ack != want {
		t.Fatal("newer policy invalidated an exact old replay", err)
	}
	changed := legacy
	changed.SchemaVersion++
	if _, err = c.UpdateResourcePolicy(ctx, changed); err == nil {
		t.Fatal("same request ID accepted a changed body")
	}
	stale := legacy
	stale.RequestID = "fresh-stale-request"
	if _, err = c.UpdateResourcePolicy(ctx, stale); err == nil {
		t.Fatal("fresh request bypassed revision checks")
	}
	if ingressCount(t, c, "requests") != 2 || ingressCount(t, c, "resource_policies") != 3 {
		t.Fatal("replay/conflict changed mutation history")
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	c = ingressOpen(t, cfg)
	current, err := c.ResourcePolicy(ctx)
	if err != nil || !bytes.Equal(encoded(current), encoded(next.Policy)) {
		t.Fatal("new policy did not survive reopen with old bootstrap config", err)
	}
	if ack, err = c.UpdateResourcePolicy(ctx, legacy); err != nil || ack != want || ingressCount(t, c, "requests") != 2 {
		t.Fatal("original replay did not survive reopen", err)
	}
}

func TestResourcePolicyUpdateValidationRollsBack(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*contracts.PolicyRequest)
		want string
	}{
		{"schema", func(r *contracts.PolicyRequest) { r.SchemaVersion++ }, "unsupported policy request"},
		{"request-ID", func(r *contracts.PolicyRequest) { r.RequestID = "" }, "request ID required"},
		{"expected-revision", func(r *contracts.PolicyRequest) { r.ExpectedRevision++ }, "revision conflict"},
		{"nonadvancing-revision", func(r *contracts.PolicyRequest) { r.Policy.Revision-- }, "revision conflict"},
		{"invalid-policy", func(r *contracts.PolicyRequest) { r.Policy.ValidatorSlots = 0 }, "invalid resource policy bounds"},
		{"controller-binding", func(r *contracts.PolicyRequest) { r.Policy.ControllerHostID = "local" }, "controller host binding"},
		{"worker-binding", func(r *contracts.PolicyRequest) { r.Policy.Hosts[1].WorkerID = "replacement" }, "host/worker binding"},
		{"post-install-overhead", func(r *contracts.PolicyRequest) {
			host := r.Policy.Hosts[1]
			host.HostID, host.WorkerID = "extra-host", "extra-worker"
			r.Policy.Hosts = append(r.Policy.Hosts, host)
			r.Policy.TransferReservation.MemoryBytes = 512 << 20
		}, "controller overhead exceeds"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, cfg := ingressFixture(t)
			request := nextResourcePolicyRequest(t, c, tc.name)
			tc.edit(&request)
			if _, err := c.UpdateResourcePolicy(context.Background(), request); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatal("update did not retain its validation failure", err)
			}
			current, err := c.ResourcePolicy(context.Background())
			if err != nil || !bytes.Equal(encoded(current), encoded(cfg.ResourcePolicy)) {
				t.Fatal("rejected update changed current policy", err)
			}
			if ingressCount(t, c, "resource_policies") != 1 || ingressCount(t, c, "host_bindings") != len(cfg.ResourcePolicy.Hosts) || ingressCount(t, c, "requests") != 0 {
				t.Fatal("rejected update partially installed policy/bindings/replay outcome")
			}
		})
	}
}

func TestResourcePolicyUpdateCommitFailureAndLostReply(t *testing.T) {
	for _, committed := range []bool{false, true} {
		name := "before-commit"
		if committed {
			name = "lost-committed-reply"
		}
		t.Run(name, func(t *testing.T) {
			c, _ := ingressFixture(t)
			ctx := context.Background()
			request := nextResourcePolicyRequest(t, c, name)
			failure := errors.New("synthetic policy commit boundary failure")
			c.testCommitBoundary = func(operation string, after bool) error {
				if operation == "request" && after == committed {
					return failure
				}
				return nil
			}
			if _, err := c.UpdateResourcePolicy(ctx, request); err != failure {
				t.Fatal("policy update concealed commit failure", err)
			}
			c.testCommitBoundary = nil
			wantRevision, wantRequests := int64(1), 0
			if committed {
				wantRevision, wantRequests = 2, 1
			}
			current, err := c.ResourcePolicy(ctx)
			if err != nil || current.Revision != wantRevision || ingressCount(t, c, "requests") != wantRequests || ingressCount(t, c, "resource_policies") != int(wantRevision) {
				t.Fatal("policy and replay outcome did not commit/roll back together", err)
			}
			ack, err := c.UpdateResourcePolicy(ctx, request)
			if err != nil || !ack.Received || ack.SchemaVersion != 1 || ingressCount(t, c, "requests") != 1 || ingressCount(t, c, "resource_policies") != 2 {
				t.Fatal("original request could not safely retry after failed/lost reply", err)
			}
		})
	}
}

func TestResourcePolicyOperationsHonorCanceledCaller(t *testing.T) {
	c, _ := ingressFixture(t)
	request := nextResourcePolicyRequest(t, c, "canceled")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.ResourcePolicy(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("policy read ignored caller cancellation", err)
	}
	if _, err := c.UpdateResourcePolicy(ctx, request); !errors.Is(err, context.Canceled) {
		t.Fatal("policy update ignored caller cancellation", err)
	}
	if ingressCount(t, c, "requests") != 0 || ingressCount(t, c, "resource_policies") != 1 {
		t.Fatal("canceled operation changed policy/history")
	}
}
