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
	_, e = tx.Exec(`CREATE INDEX IF NOT EXISTS managed_kind_due ON managed_sessions(provider_kind,active_instance,next_due,id) WHERE phase!='closed' AND phase!='unresolved';
CREATE INDEX IF NOT EXISTS managed_kind_active ON managed_sessions(provider_kind,active_instance,id) WHERE active_instance!='';
CREATE INDEX IF NOT EXISTS managed_kind_slots ON managed_sessions(provider_kind,slot_held);
CREATE TABLE IF NOT EXISTS fixed_cpu_config(id INTEGER PRIMARY KEY CHECK(id=1),instance TEXT NOT NULL,profile BLOB NOT NULL,template_host TEXT NOT NULL,runtimes BLOB NOT NULL);`)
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
