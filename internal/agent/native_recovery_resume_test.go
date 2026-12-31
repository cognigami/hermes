package agent

import (
	"context"
	"database/sql"
	"errors"
	"hermes/internal/artifacts"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"net/http"
	"os"
	"path/filepath"
	"testing"
)

func TestNativeRecoveryCallerCancelRetainsProofAndResumes(t *testing.T) {
	f := newNativeRecoveryFixture(t, 1)
	p := newNativeRecoveryPeer(t, f)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := recoveryConfig(f, p)
	cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != "/v1/reconcile" {
			t.Errorf("delivery preceded reconciliation: %s", req.URL.Path)
		}
		cancel()
		return nil, context.Canceled
	})}}
	partial, err := RecoverTerminated(ctx, cfg, f.requests[0])
	if !errors.Is(err, context.Canceled) || partial.RequestID != f.requests[0].RequestID || partial.Archived || partial.FinalAcknowledged || partial.Delivered != 1 {
		t.Fatal(partial, err)
	}
	j := recoveryJournal(t, f.root, f.requests[0].AssignmentID, false)
	if j.Termination == nil || !j.Quiescent || j.Uncertain || !j.GateClosed {
		t.Fatal("cancel lost consumed proof", j)
	}
	result, err := RecoverTerminated(context.Background(), recoveryConfig(f, p), f.requests[0])
	if err != nil || !result.Archived {
		t.Fatal(result, err)
	}
}

func TestNativeRecoveryFinalPersistedCrashBoundaries(t *testing.T) {
	for _, stage := range []string{"before-archive", "after-archive-before-inventory"} {
		t.Run(stage, func(t *testing.T) {
			f := newNativeRecoveryFixture(t, 1)
			p := newNativeRecoveryPeer(t, f)
			p.failFinal = true
			if _, err := RecoverTerminated(context.Background(), recoveryConfig(f, p), f.requests[0]); err == nil {
				t.Fatal("expected synthetic lost reply")
			}
			r := f.runners[0]
			r.j = recoveryJournal(t, f.root, f.requests[0].AssignmentID, false)
			// Model restart after the original FINAL acknowledgment was durably recorded.
			r.j.FinalSent = true
			if err := r.save(); err != nil {
				t.Fatal(err)
			}
			if stage == "after-archive-before-inventory" {
				target := filepath.Join(f.root, "completed", contracts.Hash([]byte(f.requests[0].AssignmentID)))
				if err := os.Rename(r.cfg.Root, target); err != nil {
					t.Fatal(err)
				}
			}
			originalFinalCalls := p.calls["/v1/final"]
			result, err := RecoverTerminated(context.Background(), recoveryConfig(f, p), f.requests[0])
			if err != nil || !result.FinalAcknowledged || !result.Archived {
				t.Fatal(result, err)
			}
			if p.calls["/v1/final"] != originalFinalCalls {
				t.Fatal("persisted FINAL was resent")
			}
			archived := recoveryJournal(t, f.root, f.requests[0].AssignmentID, true)
			if archived.Termination == nil || *archived.Termination != f.requests[0] || archived.Delivered != 2 {
				t.Fatal(archived)
			}
		})
	}
}

func TestNativeRecoveryRejectsIncompleteExistingSpoolWithoutSchemaRepair(t *testing.T) {
	for _, test := range []struct{ name, damage string }{
		{"missing-files", "DROP TABLE spool_files"},
		{"missing-owners", "DROP TABLE spool_owners"},
		{"missing-meta-columns", "DROP TABLE spool_meta; CREATE TABLE spool_meta(id INTEGER PRIMARY KEY,initialized INTEGER); INSERT INTO spool_meta VALUES(1,1)"},
		{"missing-file-column", "DROP TABLE spool_files; CREATE TABLE spool_files(key TEXT PRIMARY KEY,size INTEGER,owner TEXT)"},
		{"view-instead-of-table", "DROP TABLE spool_files; CREATE VIEW spool_files AS SELECT '' AS key,0 AS size,'' AS owner,0 AS verified"},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newNativeRecoveryFixture(t, 1)
			p := newNativeRecoveryPeer(t, f)
			before := recoveryJournalBytes(t, f.runners[0])
			db, err := sql.Open("sqlite", filepath.Join(f.root, "spool.sqlite"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err = db.Exec(test.damage); err != nil {
				t.Fatal(err)
			}
			var originalSchema string
			if err = db.QueryRow("SELECT group_concat(sql, ';') FROM (SELECT sql FROM sqlite_schema WHERE name IN ('spool_meta','spool_owners','spool_files') ORDER BY name)").Scan(&originalSchema); err != nil {
				t.Fatal(err)
			}
			result, err := RecoverTerminated(context.Background(), recoveryConfig(f, p), f.requests[0])
			if err == nil || result.SchemaVersion != 0 {
				t.Fatal("incomplete ledger accepted", result, err)
			}
			if string(before) != string(recoveryJournalBytes(t, f.runners[0])) || len(p.calls) != 0 {
				t.Fatal("incomplete-ledger refusal changed proof or contacted controller", p.calls)
			}
			var schemaAfter string
			if err = db.QueryRow("SELECT group_concat(sql, ';') FROM (SELECT sql FROM sqlite_schema WHERE name IN ('spool_meta','spool_owners','spool_files') ORDER BY name)").Scan(&schemaAfter); err != nil {
				t.Fatal(err)
			}
			if schemaAfter != originalSchema {
				t.Fatal("recovery repaired corrupt existing schema")
			}
		})
	}
}

func TestNativeRecoveryUpdatesExistingSpoolJournalChargeAndPreservesScratch(t *testing.T) {
	f := newNativeRecoveryFixture(t, 1)
	p := newNativeRecoveryPeer(t, f)
	scratch := filepath.Join(f.root, "blobs", ".ingress-unrelated-retained")
	if err := os.WriteFile(scratch, []byte("preserve unrelated bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	result, err := RecoverTerminated(context.Background(), recoveryConfig(f, p), f.requests[0])
	if err != nil || !result.Archived {
		t.Fatal(result, err)
	}
	if b, err := os.ReadFile(scratch); err != nil || string(b) != "preserve unrelated bytes" {
		t.Fatal("unrelated ingress modified", err)
	}
	lock, err := lockExistingHost(f.root)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	store, err := artifacts.OpenExisting(filepath.Join(f.root, "blobs"), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	h := &host{cfg: Config{Root: f.root}, store: store}
	index, err := existingRecoverySpool(context.Background(), h)
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	id := f.requests[0].AssignmentID
	relative := filepath.Join("completed", contracts.Hash([]byte(id)), "journal.json")
	info, err := os.Stat(filepath.Join(f.root, relative))
	if err != nil {
		t.Fatal(err)
	}
	var charged int64
	var owner string
	if err = index.db.QueryRow("SELECT size,owner FROM spool_files WHERE key=?", spoolKey(relative)).Scan(&charged, &owner); err != nil {
		t.Fatal(err)
	}
	if charged != info.Size() || owner != id {
		t.Fatal("stale journal charge or ownership", charged, info.Size(), owner)
	}
}
