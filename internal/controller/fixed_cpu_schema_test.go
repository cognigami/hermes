package controller

import (
	"bytes"
	"context"
	"testing"
)

func ScenarioFixedCPUAuthorityMigrationPreservesOldNativeAndFakeRows(t *testing.T, constructors HTTPConstructors) {
	f := newFiniteFixture(t, constructors)
	owner := msCreate(t, f)
	before, e := f.c.FiniteBundle(context.Background(), owner.BundleID)
	if e != nil {
		t.Fatal(e)
	}
	// Recreate ONLY the old metadata shape over genuine existing native authority.
	// No budgets/bounds/registration facts or serialized owner/bundle are rewritten.
	for _, statement := range []string{"DROP INDEX managed_kind_due", "DROP INDEX managed_kind_active", "DROP INDEX managed_kind_slots", "ALTER TABLE managed_sessions DROP COLUMN provider_kind", "ALTER TABLE finite_exports DROP COLUMN admission_kind", "ALTER TABLE finite_exports RENAME COLUMN admission_key TO registration_id"} {
		if _, e = f.c.db.Exec(statement); e != nil {
			t.Fatal(statement, e)
		}
	}
	if e = f.c.Close(); e != nil {
		t.Fatal(e)
	}
	c, e := Open(f.cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	after, e := c.FiniteBundle(context.Background(), owner.BundleID)
	if e != nil || !bytes.Equal(encoded(after), encoded(before)) {
		t.Fatal("migration changed native bundle", e)
	}
	replay, e := c.CreateManagedSession(context.Background(), ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}, f.request)
	if e != nil || !bytes.Equal(encoded(owner), encoded(replay)) {
		t.Fatal("native owner replay not preserved", e)
	}
	var kind, key, provider string
	if e = c.db.QueryRow("SELECT admission_kind,admission_key FROM finite_exports WHERE digest=?", before.BundleDigest).Scan(&kind, &key); e != nil || kind != nativeFiniteKind || key == "" {
		t.Fatal("legacy registration key lost", kind, key, e)
	}
	if e = c.db.QueryRow("SELECT provider_kind FROM managed_sessions WHERE id=?", owner.ID).Scan(&provider); e != nil || provider != "fake-native-darwin" {
		t.Fatal("legacy fake partition changed", provider, e)
	}
	tx, e := c.db.Begin()
	if e != nil {
		t.Fatal(e)
	}
	columns, e := fixedColumns(tx, "finite_exports")
	tx.Rollback()
	if e != nil || columns["registration_id"] || !columns["admission_key"] {
		t.Fatal("mixed authority schema", columns, e)
	}
	// Configuration was intentionally NOT restored after restart; immutable old
	// exports/imports/replay remain accessible independently of future permission.
	var configured int
	if e = c.db.QueryRow("SELECT count(*) FROM finite_runtime_config WHERE instance=?", c.instance).Scan(&configured); e != nil || configured != 0 {
		t.Fatal("native runtime configuration restored", configured, e)
	}
}
