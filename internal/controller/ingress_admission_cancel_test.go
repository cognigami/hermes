package controller

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func TestIngressWaitingConnectionCancellationAndAuthorityJoin(t *testing.T) {
	for _, mode := range []string{"caller", "authority"} {
		t.Run(mode, func(t *testing.T) {
			c, cfg := ingressFixture(t)
			connection, err := c.db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer connection.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			waits := c.db.Stats().WaitCount
			result := make(chan error, 1)
			go func() {
				_, release, e := c.BeginArtifactTransfer(ctx, "")
				if release != nil {
					release()
				}
				result <- e
			}()
			deadline := time.After(time.Second)
			for c.db.Stats().WaitCount == waits {
				select {
				case <-deadline:
					t.Fatal("admission did not reach occupied connection wait")
				case <-time.After(time.Millisecond):
				}
			}
			var closed chan error
			if mode == "caller" {
				cancel()
			} else {
				closed = make(chan error, 1)
				go func() { closed <- c.Close() }()
			}
			select {
			case err = <-result:
				if !errors.Is(err, context.Canceled) || errors.Is(err, sql.ErrTxDone) {
					t.Fatal("connection wait ignored cancellation", err)
				}
			case <-time.After(time.Second):
				t.Fatal("occupied connection blocked canceled admission")
			}
			if closed != nil {
				select {
				case err = <-closed:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(time.Second):
					t.Fatal("admission WG blocked authority Close")
				}
			}
			if err = connection.Close(); err != nil {
				t.Fatal(err)
			}
			if mode == "authority" {
				c = ingressOpen(t, cfg)
			}
			if ingressCount(t, c, "ingress_transfers") != 0 || len(c.transferSlots) != 0 {
				t.Fatal("unadmitted wait manufactured transfer hold")
			}
		})
	}
}

func TestIngressCallerCancellationAtAdmissionCommitKeepsIOStopped(t *testing.T) {
	for _, operation := range []string{"transfer", "artifact-intent"} {
		t.Run(operation, func(t *testing.T) {
			c, _ := ingressFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			committed, rolledBack := false, false
			c.testCommitBoundary = func(op string, done bool) error {
				if op != operation {
					return nil
				}
				if done {
					committed = true
					return nil
				}
				cancel()
				// Old BeginTx(ctx) auto-rolls back and releases the sole connection.
				// A transaction that owns this short metadata commit keeps it until return.
				// The 100ms bound is only a synthetic rollback probe, never production policy.
				probe, stop := context.WithTimeout(context.Background(), 100*time.Millisecond)
				defer stop()
				var n int
				err := c.db.QueryRowContext(probe, "SELECT 1").Scan(&n)
				rolledBack = err == nil
				if err != nil && !errors.Is(err, context.DeadlineExceeded) {
					return err
				}
				return nil
			}
			var err error
			if operation == "transfer" {
				var release func()
				_, release, err = c.BeginArtifactTransfer(ctx, "")
				if release != nil {
					release()
				}
			} else {
				err = c.PublishArtifact(ctx, contracts.Hash([]byte("abc")), 3, "", ingressNeverRead{})
			}
			c.testCommitBoundary = nil
			if !errors.Is(err, context.Canceled) || errors.Is(err, sql.ErrTxDone) || !committed {
				t.Fatalf("caller cancellation interrupted entered admission metadata: err=%v committed=%v automatic_rollback_observed=%v", err, committed, rolledBack)
			}
			if ingressCount(t, c, "ingress_transfers") != 0 || len(c.transferSlots) != 0 {
				t.Fatal("canceled admission leaked a transfer hold")
			}
		})
	}
}
