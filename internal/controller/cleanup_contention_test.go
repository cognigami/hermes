package controller

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func cleanupClaim(t *testing.T, c *Controller) *ChildClaim {
	t.Helper()
	claim, err := c.ReserveControllerChild(context.Background(), "validator", "synthetic-no-start", contracts.ResourceVector{})
	if err != nil {
		t.Fatal(err)
	}
	relative := "validation-" + claim.id
	if err = claim.ReserveScratch(context.Background(), relative, 128); err != nil {
		t.Fatal(err)
	}
	if err = os.Mkdir(filepath.Join(c.cfg.Root, relative), 0700); err != nil {
		t.Fatal(err)
	}
	return claim
}
func requireClaimCleanup(t *testing.T, c *Controller, claim *ChildClaim) {
	t.Helper()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		var exited, scratch int
		if err := c.db.QueryRow("SELECT exited,(SELECT count(*) FROM controller_storage WHERE claim_id=?) FROM validator_claims WHERE id=?", claim.id, claim.id).Scan(&exited, &scratch); err != nil {
			t.Fatal(err)
		}
		if exited == 1 && scratch == 0 {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("positive no-child proof/cleanup was discarded", exited, scratch)
		case <-tick.C:
		}
	}
}
func TestNoChildCleanupSurvivesMetadataContention(t *testing.T) {
	for _, path := range []string{"leaf-before-start", "validator-staging"} {
		t.Run(path, func(t *testing.T) {
			c, _ := ingressFixture(t)
			claim := cleanupClaim(t, c)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			connection, err := c.db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer connection.Close()
			cmd := exec.Command("/must-not-start-canceled-child")
			done := make(chan error, 1)
			go func() {
				if path == "leaf-before-start" {
					done <- runClaimedLeaf(ctx, claim, cmd)
				} else {
					_, e := c.invoke(ctx, contracts.Candidate{}, []byte("{}"), []byte("{}"), []byte("{}"), claim)
					done <- e
				}
			}()
			var result error
			returned := false
			select {
			case result = <-done:
				returned = true
			case <-time.After(500 * time.Millisecond):
				t.Error("canceled caller blocked on no-child metadata cleanup")
			}
			// Cross the former shared1s helper deadline; no child was attempted.
			<-time.After(1200 * time.Millisecond)
			if err = connection.Close(); err != nil {
				t.Fatal(err)
			}
			if !returned {
				select {
				case result = <-done:
				case <-time.After(3 * time.Second):
					t.Fatal("no-start invocation did not return")
				}
			}
			if !errors.Is(result, context.Canceled) || cmd.Process != nil {
				t.Fatal("fixture lacks actual canceled/no-start result", result, cmd.Process)
			}
			requireClaimCleanup(t, c, claim)
		})
	}
}
func TestFailedStartCleanupSurvivesMetadataContention(t *testing.T) {
	c, _ := ingressFixture(t)
	claim := cleanupClaim(t, c)
	if err := claim.Started(context.Background()); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(filepath.Join(t.TempDir(), "missing-validator"))
	startErr := cmd.Start()
	if startErr == nil || cmd.Process != nil {
		t.Fatal("fixture lacks real failed-Start/no-process proof", startErr)
	}
	connection, err := c.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan error, 1)
	go func() { done <- claim.cleanupFailedStart(ctx, cmd, startErr) }()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("failed-Start proof blocked canceled caller")
	}
	<-time.After(1200 * time.Millisecond)
	if err = connection.Close(); err != nil {
		t.Fatal(err)
	}
	requireClaimCleanup(t, c, claim)
}

func TestOwnedCleanupCloseCancelsMetadataWaitAndPreservesUnknownChild(t *testing.T) {
	for _, kind := range []string{"no-start", "returned-ingress"} {
		t.Run(kind, func(t *testing.T) {
			c, cfg := ingressFixture(t)
			unknown, err := c.ReserveControllerChild(context.Background(), "validator", "exit-unproven", contracts.ResourceVector{})
			if err != nil {
				t.Fatal(err)
			}
			if err = unknown.Started(context.Background()); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var cleanup func()
			var claim *ChildClaim
			if kind == "no-start" {
				claim = cleanupClaim(t, c)
				cleanup = func() { _ = claim.cleanupBeforeStart(ctx) }
			} else {
				_, cleanup, err = c.BeginArtifactTransfer(ctx, "")
				if err != nil {
					t.Fatal(err)
				}
				if _, err = io.Copy(io.Discard, bytes.NewReader([]byte("returned synthetic IO"))); err != nil {
					t.Fatal(err)
				}
			}
			connection, err := c.db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer connection.Close()
			cancel()
			returned := make(chan struct{})
			go func() { cleanup(); close(returned) }()
			select {
			case <-returned:
			case <-time.After(500 * time.Millisecond):
				t.Fatal("cleanup blocked canceled caller")
			}
			closed := make(chan error, 1)
			go func() { closed <- c.Close() }()
			select {
			case err = <-closed:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(500 * time.Millisecond):
				t.Fatal("cleanup metadata wait blocked authority Close")
			}
			if err = connection.Close(); err != nil {
				t.Fatal(err)
			}
			reopened := ingressOpen(t, cfg)
			var exited int
			if err = reopened.db.QueryRow("SELECT exited FROM validator_claims WHERE id=?", unknown.id).Scan(&exited); err != nil || exited != 0 {
				t.Fatal("shutdown/restart fabricated unknown child exit", exited, err)
			}
			if claim != nil {
				requireClaimCleanup(t, reopened, claim)
			}
			if held := ingressCount(t, reopened, "ingress_transfers"); held != 0 {
				t.Fatal("restart retained dead Go-transfer holds", held)
			}
		})
	}
}

func TestNoStartCleanupCannotReleaseStartedUnknownClaim(t *testing.T) {
	c, _ := ingressFixture(t)
	claim := cleanupClaim(t, c)
	if err := claim.Started(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := claim.cleanupBeforeStart(context.Background()); err == nil {
		t.Fatal("started unknown child cleaned without proof")
	}
	var exited, scratch int
	if err := c.db.QueryRow("SELECT exited,(SELECT count(*) FROM controller_storage WHERE claim_id=?) FROM validator_claims WHERE id=?", claim.id, claim.id).Scan(&exited, &scratch); err != nil || exited != 0 || scratch != 1 {
		t.Fatal("unknown child safety weakened", exited, scratch, err)
	}
}

func TestReturnedIngressCleanupSurvivesMetadataContention(t *testing.T) {
	c, _ := ingressFixture(t)
	data := []byte("synthetic completed artifact transfer")
	digest := contracts.Hash(data)
	if err := c.PublishArtifact(context.Background(), digest, int64(len(data)), "", bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, finish, err := c.BeginArtifactTransfer(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	// Real store IO has returned and its source is closed before release.
	src, err := c.store.Open(digest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.Copy(io.Discard, src); err != nil {
		src.Close()
		t.Fatal(err)
	}
	if err = src.Close(); err != nil {
		t.Fatal(err)
	}
	connection, err := c.db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	cancel()
	done := make(chan struct{})
	go func() { finish(); close(done) }()
	returned := false
	select {
	case <-done:
		returned = true
	case <-time.After(500 * time.Millisecond):
		t.Error("returned/canceled transfer blocked on metadata release")
	}
	// Cross the former5s DELETE deadline while retaining the actual IO proof.
	<-time.After(5250 * time.Millisecond)
	if err = connection.Close(); err != nil {
		t.Fatal(err)
	}
	if !returned {
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("transfer release did not return")
		}
	}
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		var held int
		if err = c.db.QueryRow("SELECT count(*) FROM ingress_transfers").Scan(&held); err != nil {
			t.Fatal(err)
		}
		if held == 0 {
			break
		}
		select {
		case <-deadline.C:
			t.Fatal("returned IO release proof was discarded", held)
		case <-tick.C:
		}
	}
}
