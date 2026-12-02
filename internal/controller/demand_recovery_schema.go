package controller

import "database/sql"

// These are per-reservation accounting facts and current retrieval evidence,
// not a second scheduler, numerical specification or execution authority.
func installDemandRecovery(tx *sql.Tx) error {
	rows, err := tx.Query("PRAGMA table_info(owners)")
	if err != nil {
		return err
	}
	primary := 0
	for rows.Next() {
		var ordinal, notnull, key int
		var name, kind string
		var fallback sql.NullString
		if err = rows.Scan(&ordinal, &name, &kind, &notnull, &fallback, &key); err != nil {
			rows.Close()
			return err
		}
		if key > 0 {
			primary++
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if primary == 2 {
		for _, statement := range []string{
			"ALTER TABLE owners RENAME TO single_unit_owners",
			"CREATE TABLE owners(run_id TEXT NOT NULL,unit_id TEXT NOT NULL,assignment_id TEXT NOT NULL REFERENCES assignments(id),PRIMARY KEY(run_id,unit_id,assignment_id),FOREIGN KEY(run_id,unit_id) REFERENCES run_units(run_id,unit_id))",
			"INSERT INTO owners SELECT run_id,unit_id,assignment_id FROM single_unit_owners",
			"DROP TABLE single_unit_owners",
		} {
			if _, err = tx.Exec(statement); err != nil {
				return err
			}
		}
	}
	_, err = tx.Exec(`CREATE INDEX IF NOT EXISTS owners_assignment ON owners(assignment_id,run_id,unit_id);
 CREATE TABLE IF NOT EXISTS assignment_unit_charges(assignment_id TEXT NOT NULL REFERENCES assignments(id),run_id TEXT NOT NULL,unit_id TEXT NOT NULL,used_at_issue INTEGER NOT NULL CHECK(used_at_issue>0),refunded INTEGER NOT NULL DEFAULT 0 CHECK(refunded IN(0,1)),PRIMARY KEY(assignment_id,unit_id),FOREIGN KEY(run_id,unit_id) REFERENCES run_units(run_id,unit_id));
 CREATE TABLE IF NOT EXISTS managed_collection_blocks(owner_id TEXT NOT NULL REFERENCES managed_sessions(id),assignment_id TEXT NOT NULL REFERENCES assignments(id),unit_id TEXT NOT NULL,execution BLOB NOT NULL,bundle_digest TEXT NOT NULL,operation_revision INTEGER NOT NULL,operation TEXT NOT NULL,status INTEGER NOT NULL CHECK(status=429),PRIMARY KEY(owner_id,assignment_id,unit_id));
 CREATE INDEX IF NOT EXISTS collection_block_member ON managed_collection_blocks(assignment_id,unit_id,owner_id);
 CREATE TABLE IF NOT EXISTS demand_replacements(assignment_id TEXT NOT NULL REFERENCES assignments(id),run_id TEXT NOT NULL,unit_id TEXT NOT NULL,witness BLOB NOT NULL,PRIMARY KEY(assignment_id,unit_id),FOREIGN KEY(run_id,unit_id) REFERENCES run_units(run_id,unit_id));`)
	return err
}
