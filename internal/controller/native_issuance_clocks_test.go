package controller

import (
	"bytes"
	"context"
	"database/sql"
	"hermes/internal/contracts"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNativeIssuanceConfigExecutionClockForms(t *testing.T) {
	for _, test := range []struct {
		name                     string
		stop, terminate, handoff time.Duration
		valid                    bool
	}{
		{"omitted", 0, 0, 0, true},
		{"bounded", time.Hour, 2 * time.Hour, 3 * time.Hour, true},
		{"equal-stop-termination", time.Hour, time.Hour, 2 * time.Hour, true},
		{"stop-only", time.Hour, 0, 0, false},
		{"terminate-only", 0, time.Hour, 0, false},
		{"handoff-only", 0, 0, time.Hour, false},
		{"no-handoff", time.Hour, 2 * time.Hour, 0, false},
		{"no-terminate", time.Hour, 0, 2 * time.Hour, false},
		{"no-stop", 0, time.Hour, 2 * time.Hour, false},
		{"negative", -time.Hour, time.Hour, 2 * time.Hour, false},
		{"negative-terminate", time.Hour, -time.Hour, 2 * time.Hour, false},
		{"negative-handoff", time.Hour, 2 * time.Hour, -time.Hour, false},
		{"stop-after-terminate", 2 * time.Hour, time.Hour, 3 * time.Hour, false},
		{"terminate-equals-handoff", time.Hour, 2 * time.Hour, 2 * time.Hour, false},
		{"terminate-after-handoff", time.Hour, 3 * time.Hour, 2 * time.Hour, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := ingressConfig(t, filepath.Join(t.TempDir(), "uncreated-root"), fixtureResourcePolicy([]string{"local"}))
			cfg.StopAfter, cfg.TerminateAfter, cfg.HandoffAfter = test.stop, test.terminate, test.handoff
			c, err := Open(cfg)
			if !test.valid {
				if c != nil {
					c.Close()
				}
				if err == nil || !strings.Contains(err.Error(), "finite profile bounds") {
					t.Fatalf("invalid bounds not rejected: %v", err)
				}
				if _, err := os.Lstat(cfg.Root); !os.IsNotExist(err) {
					t.Fatal("invalid clock config created root", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if c.cfg.StopAfter != test.stop || c.cfg.TerminateAfter != test.terminate || c.cfg.HandoffAfter != test.handoff {
				t.Fatal("controller manufactured or changed execution clocks")
			}
		})
	}
}

func TestNativeIssuanceBoundedReplayUnchangedAfterDefaultOmission(t *testing.T) {
	cfg := ingressConfig(t, filepath.Join(t.TempDir(), "controller"), fixtureResourcePolicy([]string{"local"}))
	cfg.StopAfter, cfg.TerminateAfter, cfg.HandoffAfter = 5*time.Minute, 6*time.Minute, 7*time.Minute
	c := ingressOpen(t, cfg)
	seedFixtureInventory(t, c)
	ctx := context.Background()
	s := oneSubmission("native-bounded-original")
	if _, err := c.mutate(ctx, "operator", s.RequestID, s, func(tx *sql.Tx) (any, error) { return c.submit(tx, s) }); err != nil {
		t.Fatal(err)
	}
	poll := contracts.PollRequest{SchemaVersion: 1, RequestID: "native-bounded-poll", WorkerID: "local", SessionID: "fixture-inventory"}
	pollOriginal := func(c *Controller) []byte {
		t.Helper()
		body, err := c.mutate(ctx, "worker:local", poll.RequestID, poll, func(tx *sql.Tx) (any, error) { return c.poll(tx, poll) })
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	before := time.Now().UTC()
	original := pollOriginal(c)
	after := time.Now().UTC()
	var work contracts.Work
	if err := contracts.Decode(bytes.NewReader(original), &work); err != nil || work.Assignment == nil {
		t.Fatal("missing original bounded assignment", err)
	}
	a := work.Assignment
	for _, bound := range []struct {
		value    time.Time
		duration time.Duration
	}{{a.StopNewUnitsAt, cfg.StopAfter}, {a.TerminateAt, cfg.TerminateAfter}, {a.HandoffDeadline, cfg.HandoffAfter}} {
		if bound.value.Before(before.Add(bound.duration)) || bound.value.After(after.Add(bound.duration)) {
			t.Fatal("explicit bounded library configuration not honored", bound)
		}
	}
	var manifest []byte
	if err := c.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", a.AssignmentID).Scan(&manifest); err != nil {
		t.Fatal(err)
	}
	digest, err := contracts.Digest(*a)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.StopAfter, cfg.TerminateAfter, cfg.HandoffAfter = 0, 0, 0
	restarted := ingressOpen(t, cfg)
	replay := pollOriginal(restarted)
	if !bytes.Equal(original, replay) {
		t.Fatal("default omission changed original poll replay bytes")
	}
	var stored []byte
	if err := restarted.db.QueryRow("SELECT manifest FROM assignments WHERE id=?", a.AssignmentID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(manifest, stored) {
		t.Fatal("default omission rewrote original bounded manifest")
	}
	var assignment contracts.Assignment
	if err := contracts.Decode(bytes.NewReader(stored), &assignment); err != nil {
		t.Fatal(err)
	}
	if got, err := contracts.Digest(assignment); err != nil || got != digest {
		t.Fatal("original bounded assignment digest changed", got, err)
	}
}

func ScenarioNativeIssuanceFiniteExportKeepsExplicitRequestClocks(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	if f.c.cfg.StopAfter != 0 || f.c.cfg.TerminateAfter != 0 || f.c.cfg.HandoffAfter != 0 {
		t.Fatal("fixture no longer exercises default clock omission")
	}
	omitted := f.request
	omitted.StopNewUnitsAt, omitted.TerminateAt, omitted.HandoffDeadline = time.Time{}, time.Time{}, time.Time{}
	if _, err := f.c.ExportFinite(context.Background(), omitted); err == nil {
		t.Fatal("registered native finite export accepted clock omission")
	}
	now := time.Now().UTC()
	f.request.StopNewUnitsAt, f.request.TerminateAt, f.request.HandoffDeadline = now.Add(12*time.Hour), now.Add(13*time.Hour), now.Add(14*time.Hour)
	env := f.seal(t)
	for _, member := range env.Bundle.Members {
		a := member.Work.Assignment
		if !a.StopNewUnitsAt.Equal(f.request.StopNewUnitsAt) || !a.TerminateAt.Equal(f.request.TerminateAt) || !a.HandoffDeadline.Equal(f.request.HandoffDeadline) {
			t.Fatal("default native omission capped explicit finite request", a)
		}
	}
}
