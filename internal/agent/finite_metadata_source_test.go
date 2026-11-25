package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestFiniteMetadataOverrideTracksActualManagedFileNotDatasetDefault(t *testing.T) {
	for _, location := range []string{"private", "publication", "external"} {
		t.Run(location, func(t *testing.T) {
			f := newCompactFixture(t)
			body, e := json.Marshal(f.envelope)
			if e != nil {
				t.Fatal(e)
			}
			sourceRoot := f.cfg.Config.Root
			if location == "publication" {
				sourceRoot = f.p.path
			}
			if location == "external" {
				sourceRoot = t.TempDir()
			}
			metadata := filepath.Join(sourceRoot, "sealed-bundle.json")
			if e = os.WriteFile(metadata, body, 0600); e != nil {
				t.Fatal(e)
			}
			cfg := f.cfg
			cfg.BundleMetadataPath = metadata
			cfg.BundleDirectory = filepath.Join(f.cfg.Config.Root, "readonly-inputs")
			if e = os.Mkdir(cfg.BundleDirectory, 0700); e != nil {
				t.Fatal(e)
			}
			if e = os.WriteFile(filepath.Join(cfg.BundleDirectory, "bundle.json"), []byte("not the selected owner metadata"), 0600); e != nil {
				t.Fatal(e)
			}
			owner := f.r.j.Work.Assignment.AssignmentID
			if e = f.h.trackFiniteSources(cfg, f.envelope, owner, f.p); e != nil {
				t.Fatal(e)
			}
			key := spoolKey("sealed-bundle.json")
			if location == "publication" {
				key, _ = publicationLedgerKey(f.envelope.BundleDigest, "sealed-bundle.json")
			}
			var size int64
			e = f.h.spool.db.QueryRow("SELECT size FROM spool_files WHERE key=?", key).Scan(&size)
			if location == "external" {
				if e != sql.ErrNoRows {
					t.Fatal("external deployment metadata became owned SDK copy", e)
				}
			} else if e != nil || size != int64(len(body)) {
				t.Fatal("selected exact managed metadata source untracked", size, e)
			}
			e = f.h.spool.db.QueryRow("SELECT size FROM spool_files WHERE key=?", spoolKey("readonly-inputs/bundle.json")).Scan(&size)
			if e != sql.ErrNoRows {
				t.Fatal("override also tracked nonexistent selected default", e)
			}
		})
	}
}
func TestNativeMetadataOverrideRejectedBeforeHostMutation(t *testing.T) {
	cfg, envelope := finiteAgentFixture(t, 1)
	cfg.BundleMetadataPath = filepath.Join(t.TempDir(), "sealed.json")
	if RunFinite(context.Background(), cfg, envelope) == nil {
		t.Fatal("native override accepted")
	}
	entries, e := os.ReadDir(cfg.Config.Root)
	if e != nil || len(entries) != 0 {
		t.Fatal("native override mutated host before rejection", e)
	}
}
func TestDefaultFixedMarkerHasNoPublicationWireFields(t *testing.T) {
	_, envelope := kaggleAgentFixture(t)
	marker, e := kaggleFixedBinding(envelope, nil)
	if e != nil {
		t.Fatal(e)
	}
	old := struct {
		SchemaVersion int    `json:"schema_version"`
		OwnerID       string `json:"owner_id"`
		BundleID      string `json:"bundle_id"`
		BundleDigest  string `json:"bundle_digest"`
		ProfileDigest string `json:"profile_digest"`
	}{marker.SchemaVersion, marker.OwnerID, marker.BundleID, marker.BundleDigest, marker.ProfileDigest}
	current, _ := json.Marshal(marker)
	prior, _ := json.Marshal(old)
	if string(current) != string(prior) {
		t.Fatal("default fixed-session marker bytes changed")
	}
}
