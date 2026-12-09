package controller

import (
	"context"
	"hermes/internal/contracts"
	"os/exec"
	"path/filepath"
	"testing"
)

func cpuAdmissionConfig(t *testing.T) Config {
	t.Helper()
	return Config{Root: filepath.Join(t.TempDir(), "controller"), Workers: []string{"worker"}, Profile: "synthetic-local", Runtime: "synthetic-v1", Validator: "synthetic-v1", ValidatorArgv: []string{"/not-started-by-policy-tests"}, MaxArtifactBytes: 1 << 20, ResourcePolicy: fixtureResourcePolicy([]string{"worker"})}
}

func TestNewResourcePolicyRejectsZeroValidatorCPU(t *testing.T) {
	cfg := cpuAdmissionConfig(t)
	cfg.ResourcePolicy.ValidatorReservation.CPUMilli = 0
	c, err := Open(cfg)
	if err == nil {
		c.Close()
		t.Fatal("fresh controller admitted zero validator CPU")
	}
	cfg.ResourcePolicy.ValidatorReservation.CPUMilli = 125
	c, err = Open(cfg)
	if err != nil {
		t.Fatal("positive policy rejected", err)
	}
	defer c.Close()
	ctx := context.Background()
	claim, err := c.ReserveControllerChild(ctx, "validator", "positive-cpu", contracts.ResourceVector{})
	if err != nil {
		t.Fatal(err)
	}
	if resources, err := claim.Resources(ctx); err != nil || resources.CPUMilli != 125 {
		t.Fatal("approved CPU changed at reservation", resources, err)
	}
	if err = claim.CancelBeforeStart(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestLegacyZeroValidatorCPUReopensWithoutNewChildAuthority(t *testing.T) {
	cfg := cpuAdmissionConfig(t)
	c, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	// Synthesize a store from the old admission rule; never inspect a live root.
	legacy := *cfg.ResourcePolicy
	legacy.ValidatorReservation.CPUMilli = 0
	digest, _ := contracts.Digest(legacy)
	if _, err = c.db.Exec("UPDATE resource_policies SET digest=?,manifest=? WHERE revision=?", digest, encoded(legacy), legacy.Revision); err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		id     string
		exited int
	}{{"historical-exit", 1}, {"historical-unstarted", 0}} {
		if _, err = c.db.Exec("INSERT INTO validator_claims(id,resources,instance,exited) VALUES(?,?,?,?)", row.id, encoded(childResources{"validator", "legacy", legacy.ValidatorReservation}), c.instance, row.exited); err != nil {
			t.Fatal(err)
		}
	}
	// The preexisting start path must also refuse a retained zero-CPU claim.
	old := &ChildClaim{c, "historical-unstarted", c.instance}
	cmd := exec.Command("/must-not-start-zero-cpu")
	if err = runClaimedLeaf(context.Background(), old, cmd); err == nil || cmd.Process != nil {
		t.Fatal("legacy zero-CPU claim started a new child", err)
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.ResourcePolicy = &legacy
	c, err = Open(cfg)
	if err != nil {
		t.Fatal("existing zero-CPU policy/evidence became unreadable", err)
	}
	defer c.Close()
	var exited int
	if err = c.db.QueryRow("SELECT exited FROM validator_claims WHERE id='historical-exit'").Scan(&exited); err != nil || exited != 1 {
		t.Fatal("historical exit proof changed", exited, err)
	}
	if _, err = c.ReserveControllerChild(context.Background(), "validator", "new-zero-cpu", contracts.ResourceVector{}); err == nil {
		t.Fatal("retained zero-CPU policy authorized new admission")
	}
	var claims int
	if err = c.db.QueryRow("SELECT count(*) FROM validator_claims").Scan(&claims); err != nil || claims != 2 {
		t.Fatal("refused admission left a new claim", claims, err)
	}
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	legacy.Revision++
	if err = c.installPolicy(tx, legacy); err == nil {
		t.Fatal("new revision bypassed positive CPU admission")
	}
	legacy.ValidatorReservation.CPUMilli = 125
	if err = c.installPolicy(tx, legacy); err != nil {
		t.Fatal("positive replacement policy rejected", err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	claim, err := c.ReserveControllerChild(context.Background(), "validator", "new-positive-cpu", contracts.ResourceVector{})
	if err != nil {
		t.Fatal("normal admission did not recover with corrected policy", err)
	}
	if err = claim.CancelBeforeStart(context.Background()); err != nil {
		t.Fatal(err)
	}
}
