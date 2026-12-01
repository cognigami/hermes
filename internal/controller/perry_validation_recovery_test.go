package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
	"hermes/internal/platform"
	"hermes/testdata/synthetic"
)

// A real native leaf validator, selected only by its explicit test argv.
func TestPerryValidatorProcess(t *testing.T) {
	marker := -1
	for i, arg := range os.Args {
		if arg == "--" {
			marker = i
			break
		}
	}
	if marker < 0 || marker+1 >= len(os.Args) {
		return
	}
	control := os.Args[marker+1]
	flags := flag.NewFlagSet("owned-validator", flag.ContinueOnError)
	manifest := flags.String("manifest", "", "")
	root := flags.String("root", "", "")
	unitFile := flags.String("unit", "", "")
	if err := flags.Parse(os.Args[marker+2:]); err != nil {
		os.Exit(2)
	}
	mode, err := os.ReadFile(filepath.Join(control, "mode"))
	if err != nil {
		os.Exit(2)
	}
	if string(mode) == "hold" {
		lock, err := os.OpenFile(filepath.Join(control, "leaf.lock"), os.O_RDWR, 0600)
		if err != nil {
			os.Exit(2)
		}
		if unix.Flock(int(lock.Fd()), unix.LOCK_EX) != nil {
			os.Exit(2)
		}
		time.Sleep(30 * time.Second)
		os.Exit(3)
	}
	var candidate contracts.Candidate
	var unit contracts.Unit
	if synthetic.Load(*manifest, &candidate) != nil || synthetic.Load(*unitFile, &unit) != nil || candidate.Validate() != nil || unit.Validate() != nil {
		os.Exit(2)
	}
	valid := candidate.UnitID == unit.UnitID && candidate.SpecDigest == unit.SpecDigest && candidate.Outcome == "complete" && len(candidate.Files) == 1
	for _, file := range candidate.Files {
		body, err := synthetic.ReadFile(*root, file.Path)
		if err != nil || int64(len(body)) != file.Artifact.Size || contracts.Hash(body) != file.Artifact.Digest {
			os.Exit(2)
		}
		var result synthetic.Result
		if contracts.Decode(bytes.NewReader(body), &result) != nil {
			os.Exit(2)
		}
		valid = valid && result.UnitID == unit.UnitID && result.SpecDigest == unit.SpecDigest && result.Value == synthetic.Expected(unit.UnitID, unit.SpecDigest)
	}
	if json.NewEncoder(os.Stdout).Encode(contracts.Verdict{SchemaVersion: 1, Valid: valid, Reason: "native pinned synthetic validation"}) != nil {
		os.Exit(2)
	}
	os.Exit(0)
}

func perryPendingValidation(t *testing.T) (*fcFixture, string, string) {
	t.Helper()
	f := fcNew(t)
	fcSubmit(t, f.c, "perry-validation", nil)
	_, bundle := fcPlan(t, f)
	member := bundle.Bundle.Members[0]
	candidate, data := singleCandidate(*member.Work.Assignment, member.Work.Units[0])
	ref := candidate.Files[0].Artifact
	if err := f.c.PublishFiniteArtifact(context.Background(), bundle.BundleDigest, member.AssignmentDigest, candidate.AssignmentID, ref.Digest, ref.Size, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.c.ImportFiniteCandidate(context.Background(), bundle.BundleDigest, contracts.CandidateReport{Receipt: finiteReceipt(*member.Work.Assignment, "perry-validation-candidate"), Candidate: candidate}); err != nil {
		t.Fatal(err)
	}
	control := t.TempDir()
	if err := os.WriteFile(filepath.Join(control, "mode"), []byte("hold"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(control, "leaf.lock"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	f.cfg.ValidatorArgv = []string{executable, "-test.run=^TestPerryValidatorProcess$", "--", control}
	f.c.cfg.ValidatorArgv = f.cfg.ValidatorArgv
	return f, control, bundle.Bundle.Members[0].Work.Assignment.RunID
}
func perryWaitValidator(t *testing.T, control string, done <-chan error) {
	t.Helper()
	file, err := os.OpenFile(filepath.Join(control, "leaf.lock"), os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		unix.Flock(int(file.Fd()), unix.LOCK_UN)
		select {
		case err := <-done:
			t.Fatal("validator ended before holding native lifetime lock", err)
		case <-deadline.C:
			t.Fatal("native validator did not hold lifetime lock")
		case <-tick.C:
		}
	}
}
func perryValidationState(t *testing.T, c *Controller, run string) (int, string, string) {
	t.Helper()
	var attempts int
	var state, reason string
	if err := c.db.QueryRow("SELECT attempts,state,reason FROM candidates WHERE run_id=?", run).Scan(&attempts, &state, &reason); err != nil {
		t.Fatal(err)
	}
	return attempts, state, reason
}
func TestPerryValidatorGracefulStopsDoNotExhaustAttempts(t *testing.T) {
	f, control, run := perryPendingValidation(t)
	c := f.c
	t.Cleanup(func() { c.Close() })
	for cycle := 0; cycle < 4; cycle++ {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- c.validateNext(ctx); close(done) }()
		t.Cleanup(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Error("owned validator did not join during test cleanup")
			}
		})
		perryWaitValidator(t, control, done)
		cancel()
		select {
		case err := <-done:
			if err != nil && !platform.IsPureCancellation(err) {
				t.Fatal("graceful validation exit hid independent failure", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("owned validator was not joined")
		}
		attempts, state, _ := perryValidationState(t, c, run)
		if attempts != 0 || state != "pending" {
			t.Fatalf("graceful stop consumed attempt: cycle=%d attempts=%d state=%s", cycle, attempts, state)
		}
		resources, err := c.ResourceStatus(context.Background(), f.cfg.ResourcePolicy.ControllerHostID)
		if err != nil || len(resources.ControllerChildren) != 0 {
			t.Fatal("native child retained after graceful exit", resources.ControllerChildren, err)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		c, err = Open(f.cfg)
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(control, "mode"), []byte("accept"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.validateNext(context.Background()); err != nil {
		t.Fatal(err)
	}
	status, err := c.Status(context.Background(), run)
	if err != nil || status.Accepted != 1 || status.ValidationFailures != 0 {
		t.Fatal("good candidate stranded after repeated graceful stop", status, err)
	}
	attempts, state, _ := perryValidationState(t, c, run)
	if attempts != 1 || state != "valid" {
		t.Fatal("completed native validation was not charged exactly once", attempts, state)
	}
}
func TestPerryValidatorInternalTimeoutAndSQLFailureStayCharged(t *testing.T) {
	for _, mode := range []string{"internal-timeout", "sql-failure", "cleanup-failure"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "cleanup-failure" && os.Geteuid() == 0 {
				t.Skip("permission-based private scratch failure requires nonroot")
			}
			f, control, run := perryPendingValidation(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			independent := errors.New("independent acceptance metadata failure")
			if mode == "sql-failure" {
				f.c.testCommitBoundary = func(operation string, committed bool) error {
					if operation == "acceptance" && !committed {
						return errors.Join(context.Canceled, sql.ErrTxDone, independent)
					}
					return nil
				}
				defer func() { f.c.testCommitBoundary = nil }()
			}
			done := make(chan error, 1)
			go func() { done <- f.c.validateNext(ctx); close(done) }()
			t.Cleanup(func() {
				cancel()
				select {
				case <-done:
				case <-time.After(3 * time.Second):
					t.Error("owned validator did not join during test cleanup")
				}
			})
			perryWaitValidator(t, control, done)
			var scratch string
			if mode == "cleanup-failure" {
				var relative string
				if err := f.c.db.QueryRow("SELECT path FROM controller_storage WHERE claim_id IN (SELECT id FROM validator_claims WHERE exited=0)").Scan(&relative); err != nil {
					t.Fatal(err)
				}
				scratch = filepath.Join(f.cfg.Root, relative)
				if err := os.Chmod(scratch, 0500); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { os.Chmod(scratch, 0700); f.c.cleanupExitedScratch(context.Background()) })
			}
			if mode != "internal-timeout" {
				cancel()
			}
			var result error
			select {
			case result = <-done:
			case <-time.After(8 * time.Second):
				t.Fatal("validator timeout/cleanup did not join")
			}
			attempts, state, reason := perryValidationState(t, f.c, run)
			if attempts != 1 {
				t.Fatal("independent failure or internal deadline refunded attempt", attempts, state)
			}
			if mode == "internal-timeout" {
				if result != nil || ctx.Err() != nil || state != "operational_failed" || !strings.Contains(reason, "deadline exceeded") {
					t.Fatal("internal five-second timeout lost charge/reason", result, state, reason)
				}
			} else if mode == "sql-failure" {
				if !errors.Is(result, sql.ErrTxDone) || !errors.Is(result, independent) || !errors.Is(result, context.Canceled) {
					t.Fatal(fmt.Sprintf("SQL/cancellation siblings lost: %v", result))
				}
			} else if !errors.Is(result, context.Canceled) || !errors.Is(result, os.ErrPermission) || platform.IsPureCancellation(result) || state != "operational_failed" || reason == "" {
				t.Fatal("independent scratch cleanup failure hidden or refunded", result, state)
			}
		})
	}
}
