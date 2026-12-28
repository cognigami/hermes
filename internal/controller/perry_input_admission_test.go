package controller

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"

	"hermes/internal/contracts"
)

func perryInputController(t *testing.T, spools ...int64) *Controller {
	t.Helper()
	p := fixtureResourcePolicy([]string{"local"})
	p.TransferReservation.SpoolBytes = 128 << 20
	for i := range p.Hosts {
		p.Hosts[i].Limits.SpoolBytes = 1 << 30
	}
	p.Profiles = nil
	for i, size := range spools {
		id := "synthetic-local"
		if i != 0 {
			id = "known-input-large"
		}
		p.Profiles = append(p.Profiles, contracts.ResourceProfile{ID: id, Conservative: true, Allocation: contracts.Allocation{Resources: contracts.ResourceVector{CPUMilli: 250, MemoryBytes: 64 << 20, SpoolBytes: size}}})
	}
	cfg := ingressConfig(t, filepath.Join(t.TempDir(), "controller"), p)
	cfg.MaxArtifactBytes = 256 << 20
	c := ingressOpen(t, cfg)
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	r := contracts.WorkerRegistration{SchemaVersion: 1, RequestID: "perry-input-register", WorkerID: "local", SessionID: "perry-input-session", HostID: "local", GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, TotalSpoolBytes: new(int64), Observed: contracts.HostObservation{Resources: contracts.ResourceVector{CPUMilli: 1000, MemoryBytes: 512 << 20, SpoolBytes: 1 << 30}, AvailableSpoolBytes: 1 << 30, HardTreeMemory: "unknown", Source: "synthetic_test"}}
	if _, err = c.registerHost(tx, r); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return c
}
func perryInputArtifact(t *testing.T, c *Controller, size int64, salt byte) contracts.Artifact {
	t.Helper()
	file, err := os.Create(filepath.Join(t.TempDir(), "synthetic-input"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err = file.Truncate(size); err != nil {
		t.Fatal(err)
	}
	if _, err = file.WriteAt([]byte{salt}, 0); err != nil {
		t.Fatal(err)
	}
	hash := sha256.New()
	if _, err = io.Copy(hash, file); err != nil {
		t.Fatal(err)
	}
	ref := contracts.Artifact{Digest: hex.EncodeToString(hash.Sum(nil)), Size: size, MediaType: "application/octet-stream"}
	if _, err = file.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	if err = c.PublishArtifact(context.Background(), ref.Digest, ref.Size, "", file); err != nil {
		t.Fatal(err)
	}
	return ref
}
func perryInputSubmit(t *testing.T, c *Controller, run string, inputs [][]contracts.Artifact, preparation []contracts.Artifact) {
	t.Helper()
	s := oneSubmission(run)
	s.Units = nil
	s.Packages[0].Units = nil
	s.Packages[0].Preparation = preparation
	for i, refs := range inputs {
		id := run + "-a"
		if i > 0 {
			id = run + "-b"
		}
		unit := contracts.Unit{SchemaVersion: 1, UnitID: id, SpecDigest: contracts.Hash([]byte(id)), Operation: "synthetic-v1", Runtime: c.cfg.Runtime, Validator: c.cfg.Validator, Inputs: refs}
		s.Units = append(s.Units, unit)
		s.Packages[0].Units = append(s.Packages[0].Units, contracts.UnitRef{UnitID: id, SpecDigest: unit.SpecDigest})
	}
	if _, err := c.mutate(context.Background(), "operator", s.RequestID, s, func(tx *sql.Tx) (any, error) { return c.submit(tx, s) }); err != nil {
		t.Fatal(err)
	}
}
func perryInputPoll(t *testing.T, c *Controller, id string) contracts.Work {
	t.Helper()
	request := contracts.PollRequest{SchemaVersion: 1, RequestID: id, WorkerID: "local", SessionID: "perry-input-session"}
	body, err := c.mutate(context.Background(), "worker:local", id, request, func(tx *sql.Tx) (any, error) { return c.poll(tx, request) })
	if err != nil {
		t.Fatal(err)
	}
	var work contracts.Work
	if err = contracts.Decode(bytes.NewReader(body), &work); err != nil {
		t.Fatal(err)
	}
	return work
}

func TestPerryInputKnownColdMinimumBeforeIssuance(t *testing.T) {
	for _, large := range []bool{false, true} {
		t.Run(map[bool]string{false: "wait", true: "larger-approved"}[large], func(t *testing.T) {
			spools := []int64{64 << 20}
			if large {
				spools = append(spools, 201<<20) // Explicit test approval includes metadata room, not just two blob copies.
			}
			c := perryInputController(t, spools...)
			ref := perryInputArtifact(t, c, 100<<20, 1)
			perryInputSubmit(t, c, "perry-cold", [][]contracts.Artifact{{ref}}, nil)
			var opens atomic.Int64
			c.store.TestObserveOpen = func(string) { opens.Add(1) }
			work := perryInputPoll(t, c, "perry-cold-poll")
			if !large {
				if work.Assignment != nil || ingressCount(t, c, "assignments") != 0 {
					t.Fatal("100MiB cold input issued into 64MiB spool")
				}
			} else if work.Assignment == nil || work.Assignment.Profile != "known-input-large" || work.Assignment.Allocation.Resources.SpoolBytes != 201<<20 {
				t.Fatal("sufficient approved cold-cache plus private-copy profile not selected", work.Assignment)
			}
			if opens.Load() != 0 {
				t.Fatal("admission opened immutable input payload", opens.Load())
			}
		})
	}
}
func TestPerryInputKnownMetadataAloneRequiresSpool(t *testing.T) {
	c := perryInputController(t, 1, 8192)
	perryInputSubmit(t, c, "perry-metadata", [][]contracts.Artifact{nil}, nil)
	work := perryInputPoll(t, c, "perry-metadata-poll")
	if work.Assignment == nil || work.Assignment.Profile != "known-input-large" {
		t.Fatal("known package/unit JSON fit was ignored for a no-input unit", work.Assignment)
	}
}

func TestPerryInputSelectedUnionAndSharedPreparationDedup(t *testing.T) {
	for _, mode := range []string{"grow-profile", "partial-batch", "shared-digest"} {
		t.Run(mode, func(t *testing.T) {
			spools := []int64{64 << 20}
			if mode == "grow-profile" {
				spools = append(spools, 81<<20) // Explicit room for known and eventual full launch metadata.
			}
			c := perryInputController(t, spools...)
			first := perryInputArtifact(t, c, 20<<20, 1)
			second := first
			if mode != "shared-digest" {
				second = perryInputArtifact(t, c, 20<<20, 2)
			}
			var preparation []contracts.Artifact
			if mode == "shared-digest" {
				preparation = []contracts.Artifact{first}
			}
			perryInputSubmit(t, c, "perry-union", [][]contracts.Artifact{{first}, {second}}, preparation)
			var opens atomic.Int64
			c.store.TestObserveOpen = func(string) { opens.Add(1) }
			work := perryInputPoll(t, c, "perry-union-poll")
			if work.Assignment == nil {
				t.Fatal("ready work was all dropped")
			}
			want := 2
			if mode == "partial-batch" {
				want = 1
			}
			if len(work.Assignment.Units) != want {
				t.Fatal("selected input union overbooked or discarded a fitting partial batch", len(work.Assignment.Units), want)
			}
			if mode == "grow-profile" && work.Assignment.Profile != "known-input-large" {
				t.Fatal("whole selected union did not upgrade approved profile")
			}
			if mode == "shared-digest" && work.Assignment.Profile != "synthetic-local" {
				t.Fatal("same preparation/input digest charged as multiple physical copies")
			}
			if opens.Load() != 0 {
				t.Fatal("metadata selection opened shared payload")
			}
		})
	}
}
