package controller

import (
	"database/sql"
)

const fixedCPUKind = "kaggle_cpu4"
const fixedCPUPlannedKind = "kaggle_cpu4_planned"
const nativeFiniteKind = "registered_native"

// Upgrade the existing authority metadata and private staging column. Original
// keys, constraints, owner manifests, bundle bytes and budgets are preserved.
func (c *Controller) initFixedCPUSchema() error {
	tx, e := c.db.Begin()
	if e != nil {
		return e
	}
	defer tx.Rollback()
	columns, e := fixedColumns(tx, "finite_exports")
	if e != nil {
		return e
	}
	if columns["registration_id"] {
		if _, e = tx.Exec("ALTER TABLE finite_exports RENAME COLUMN registration_id TO admission_key"); e != nil {
			return e
		}
	}
	if !columns["admission_kind"] {
		if _, e = tx.Exec("ALTER TABLE finite_exports ADD COLUMN admission_kind TEXT NOT NULL DEFAULT 'registered_native'"); e != nil {
			return e
		}
	}
	columns, e = fixedColumns(tx, "managed_sessions")
	if e != nil {
		return e
	}
	if !columns["provider_kind"] {
		if _, e = tx.Exec("ALTER TABLE managed_sessions ADD COLUMN provider_kind TEXT NOT NULL DEFAULT 'fake-native-darwin'"); e != nil {
			return e
		}
	}
	if !columns["input_stage"] {
		if _, e = tx.Exec("ALTER TABLE managed_sessions ADD COLUMN input_stage BLOB"); e != nil {
			return e
		}
	}
	for _, column := range []struct{ name, declaration string }{
		{"standing_service", "TEXT NOT NULL DEFAULT ''"},
		{"standing_ordinal", "INTEGER NOT NULL DEFAULT 0"},
		{"standing_config_digest", "TEXT NOT NULL DEFAULT ''"},
		{"standing_approval_digest", "TEXT NOT NULL DEFAULT ''"},
		{"capacity_refused", "INTEGER NOT NULL DEFAULT 0 CHECK(capacity_refused IN(0,1))"},
		{"terminal_status", "TEXT NOT NULL DEFAULT ''"},
		{"terminal_observed_at", "INTEGER NOT NULL DEFAULT 0"},
		{"collection_page", "BLOB"},
		{"notebook_failure_reason", "TEXT NOT NULL DEFAULT ''"},
	} {
		if !columns[column.name] {
			if _, e = tx.Exec("ALTER TABLE managed_sessions ADD COLUMN " + column.name + " " + column.declaration); e != nil {
				return e
			}
		}
	}
	// Old partial due indexes excluded unresolved owners entirely. The query
	// now admits only their exact all-accepted read-only recovery exception.
	for _, index := range []string{"managed_standing_due", "managed_kind_due"} {
		var old bool
		if e = tx.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name=? AND sql LIKE '%unresolved%')", index).Scan(&old); e != nil {
			return e
		}
		if old {
			if _, e = tx.Exec("DROP INDEX " + index); e != nil {
				return e
			}
		}
	}
	_, e = tx.Exec(`CREATE INDEX IF NOT EXISTS managed_cpu_capacity_retry ON managed_sessions(capacity_refused,next_due,id);
CREATE UNIQUE INDEX IF NOT EXISTS managed_standing_ordinal ON managed_sessions(standing_service,standing_ordinal) WHERE standing_service!='';
CREATE INDEX IF NOT EXISTS managed_standing_due ON managed_sessions(standing_service,active_instance,next_due,id) WHERE phase!='closed';
CREATE INDEX IF NOT EXISTS managed_standing_observe_due ON managed_sessions(standing_service,next_due,id) WHERE phase='running';
CREATE INDEX IF NOT EXISTS managed_kind_due ON managed_sessions(provider_kind,active_instance,next_due,id) WHERE phase!='closed';
CREATE INDEX IF NOT EXISTS managed_kind_active ON managed_sessions(provider_kind,active_instance,id) WHERE active_instance!='';
CREATE INDEX IF NOT EXISTS managed_kind_slots ON managed_sessions(provider_kind,slot_held);
CREATE TABLE IF NOT EXISTS fixed_cpu_config(id INTEGER PRIMARY KEY CHECK(id=1),instance TEXT NOT NULL,profile BLOB NOT NULL,template_host TEXT NOT NULL,runtimes BLOB NOT NULL);` + managedMemorySchema)
	if e != nil {
		return e
	}
	return tx.Commit()
}
func fixedColumns(tx *sql.Tx, table string) (map[string]bool, error) {
	// Callers supply these two constant schema names, never user identifiers.
	rows, e := tx.Query("PRAGMA table_info(" + table + ")")
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	columns := map[string]bool{}
	for rows.Next() {
		var ordinal, notnull, primary int
		var name, kind string
		var fallback sql.NullString
		if e = rows.Scan(&ordinal, &name, &kind, &notnull, &fallback, &primary); e != nil {
			return nil, e
		}
		columns[name] = true
	}
	return columns, rows.Err()
}
