package controller

import (
	"context"
	"encoding/base64"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func TestPreparationInventoryOnlyReadsOriginalManifestMetadata(t *testing.T) {
	f, owner, _ := preparationFixture(t, false, true)
	var stateBody []byte
	if err := f.c.db.QueryRow("SELECT input_stage FROM managed_sessions WHERE id=?", owner.ID).Scan(&stateBody); err != nil {
		t.Fatal(err)
	}
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	state, exists, err := managedCPUInputRead(tx, owner.ID)
	tx.Rollback()
	if err != nil || !exists {
		t.Fatal(err)
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(filepath.Join(f.cfg.Root, "artifacts"))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() != state.Manifest.Digest {
			if err = os.Remove(filepath.Join(f.cfg.Root, "artifacts", entry.Name())); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Store bootstrap would remove this; a metadata-only admin must not.
	scratch := filepath.Join(f.cfg.Root, "artifacts", ".ingress-retain-fixture")
	if err = os.WriteFile(scratch, []byte("protected abandoned scratch"), 0600); err != nil {
		t.Fatal(err)
	}
	view := preparationInspectOne(t, f.cfg.Root, owner.ID)
	if !view.CanRetire {
		t.Fatal("opened or demanded original payload", view.Blocker)
	}
	if _, err = RetirePreparation(context.Background(), f.cfg.Root, preparationRequest(view)); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(scratch); err != nil {
		t.Fatal("store initialization cleaned scratch", err)
	}
}

func TestPreparationInventoryInvalidManifestAndCapabilitiesStayBlocked(t *testing.T) {
	for _, kind := range []string{"missing", "corrupt", "symlink", "private-checkpoint"} {
		t.Run(kind, func(t *testing.T) {
			f, owner, _ := preparationFixture(t, false, true)
			tx, err := f.c.db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			state, _, err := managedCPUInputRead(tx, owner.ID)
			tx.Rollback()
			if err != nil {
				t.Fatal(err)
			}
			if kind == "private-checkpoint" {
				if _, err = f.c.db.Exec("UPDATE managed_sessions SET input_stage='{}' WHERE id=?", owner.ID); err != nil {
					t.Fatal(err)
				}
			}
			if err = f.c.Close(); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(f.cfg.Root, "artifacts", state.Manifest.Digest)
			switch kind {
			case "missing":
				err = os.Remove(path)
			case "corrupt":
				err = os.WriteFile(path, []byte("corrupt synthetic manifest"), 0600)
			case "symlink":
				target := filepath.Join(t.TempDir(), "outside-metadata")
				if err = os.WriteFile(target, []byte("not an input manifest"), 0600); err != nil {
					t.Fatal(err)
				}
				if err = os.Remove(path); err != nil {
					t.Fatal(err)
				}
				err = os.Symlink(target, path)
			}
			if err != nil {
				t.Fatal(err)
			}
			view := preparationInspectOne(t, f.cfg.Root, owner.ID)
			if view.CanRetire || view.Blocker == "" || strings.Contains(string(encoded(view)), "PRIVATE") {
				t.Fatal("unsafe original metadata exposed or approved")
			}
		})
	}
}

func TestPreparationInventoryKeysetIncludesUnsafeOwnersAndExcludesClosedHistory(t *testing.T) {
	f, original, env := preparationFixture(t, false, false)
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 150; i++ {
		owner := original
		owner.ID = fmt.Sprintf("inventory-owner-%03d", i)
		owner.BundleID = fmt.Sprintf("inventory-bundle-%03d", i)
		owner.BundleDigest = contracts.Hash([]byte(owner.ID))
		// Repeated due keys in different active groups exercise the complete
		// existing index tuple, including the final ID tie-breaker.
		owner.NextDue = time.UnixMilli(100)
		if i%3 == 1 {
			owner.ActiveInstance = "synthetic-active-a"
		}
		if i%3 == 2 {
			owner.ActiveInstance = "synthetic-active-b"
		}
		if i >= 70 {
			owner.Phase = ManagedClosed
			owner.SlotHeld = false
		}
		// Deliberately inconsistent identity: inventory must project a blocker,
		// not filter these owners away or approve any effect.
		if _, err = tx.Exec(`INSERT INTO finite_exports(bundle_id,worker_id,session_id,admission_key,digest,manifest,admission_kind) VALUES(?,?,?,?,?,?,?)`, owner.BundleID, env.Bundle.WorkerID, env.Bundle.SessionID, owner.ID, owner.BundleDigest, encoded(env), fixedCPUKind); err != nil {
			t.Fatal(err)
		}
		if err = managedInsert(tx, owner); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	rows, err := f.c.db.Query("EXPLAIN QUERY PLAN "+preparationInventoryQuery, fixedCPUPlannedKind, "", int64(math.MinInt64), "")
	if err != nil {
		t.Fatal(err)
	}
	searched := false
	for rows.Next() {
		var queryID, parent, unused int
		var detail string
		if err = rows.Scan(&queryID, &parent, &unused, &detail); err != nil {
			t.Fatal(err)
		}
		t.Log(detail)
		if strings.Contains(detail, "SCAN") || strings.Contains(detail, "USE TEMP B-TREE") {
			t.Fatal("unbounded page plan", detail)
		}
		if strings.Contains(detail, "SEARCH") && strings.Contains(detail, "managed_kind_due") && strings.Contains(detail, "provider_kind=?") && strings.Contains(detail, "active_instance") {
			searched = true
		}
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if !searched {
		t.Fatal("missing provider/tuple range seek")
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	after := ""
	pages := 0
	for {
		page, err := InspectPreparations(context.Background(), f.cfg.Root, "", after)
		if err != nil {
			t.Fatal(err)
		}
		pages++
		if len(page.Owners) > 64 || len(encoded(page)) > preparationMetadataLimit {
			t.Fatal("unbounded page")
		}
		for _, owner := range page.Owners {
			if seen[owner.OwnerID] || owner.Phase == string(ManagedClosed) {
				t.Fatal("duplicate or closed owner")
			}
			seen[owner.OwnerID] = true
			if strings.HasPrefix(owner.OwnerID, "inventory-owner-") && (owner.CanRetire || owner.Blocker == "") {
				t.Fatal("unsafe owner omitted blocker")
			}
		}
		if page.NextAfter == "" {
			break
		}
		if page.NextAfter == after {
			t.Fatal("cursor did not advance")
		}
		if _, err := decodePreparationCursor(page.NextAfter); err != nil {
			t.Fatal("invalid opaque cursor", err)
		}
		after = page.NextAfter
	}
	if pages != 2 || len(seen) != 71 {
		t.Fatal("incomplete bounded namespace", pages, len(seen))
	}
}

func TestPreparationInventoryCursorSurvivesLastOwnerRetirement(t *testing.T) {
	f, original, env := preparationFixture(t, false, false)
	original.NextDue = time.UnixMilli(1000)
	tx, err := f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if err = managedSave(tx, original); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 70; i++ {
		owner := original
		owner.ID = fmt.Sprintf("cursor-owner-%03d", i)
		owner.BundleID = fmt.Sprintf("cursor-bundle-%03d", i)
		owner.BundleDigest = contracts.Hash([]byte(owner.ID))
		owner.NextDue = time.UnixMilli(999)
		if i >= 63 {
			owner.NextDue = time.UnixMilli(1001)
		}
		if _, err = tx.Exec(`INSERT INTO finite_exports(bundle_id,worker_id,session_id,admission_key,digest,manifest,admission_kind) VALUES(?,?,?,?,?,?,?)`, owner.BundleID, env.Bundle.WorkerID, env.Bundle.SessionID, owner.ID, owner.BundleDigest, encoded(env), fixedCPUKind); err != nil {
			t.Fatal(err)
		}
		if err = managedInsert(tx, owner); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	first, err := InspectPreparations(context.Background(), f.cfg.Root, "", "")
	if err != nil || len(first.Owners) != 64 {
		t.Fatal("first page", err)
	}
	last := first.Owners[len(first.Owners)-1]
	if last.OwnerID != original.ID || !last.CanRetire {
		t.Fatal("original is not final page member", last.Blocker)
	}
	cursor, err := decodePreparationCursor(first.NextAfter)
	if err != nil || cursor.ID != original.ID || cursor.NextDue != 1000 || cursor.ActiveInstance != "" {
		t.Fatal("cursor lost original tuple", cursor, err)
	}
	// Retirement changes next_due to now, beyond all remaining synthetic keys.
	// A cursor implemented by relooking up the owner would skip the remainder.
	if _, err = RetirePreparation(context.Background(), f.cfg.Root, preparationRequest(last)); err != nil {
		t.Fatal(err)
	}
	second, err := InspectPreparations(context.Background(), f.cfg.Root, "", first.NextAfter)
	if err != nil || len(second.Owners) != 7 || second.NextAfter != "" {
		t.Fatal("retirement invalidated stable keyset", len(second.Owners), err)
	}
	for _, owner := range second.Owners {
		if owner.OwnerID == original.ID {
			t.Fatal("retired owner repeated")
		}
	}
}

func TestPreparationInventoryRejectsInvalidCursor(t *testing.T) {
	for _, value := range []string{
		"not-an-opaque-cursor", strings.Repeat("a", 1025),
		base64.RawURLEncoding.EncodeToString([]byte(`{"active_instance":"","next_due":0,"id":""}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"active_instance":"","id":"owner"}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"active_instance":"","next_due":0,"id":"owner","extra":true}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"active_instance":"","next_due":0,"id":"owner"} {}`)),
		base64.RawURLEncoding.EncodeToString(encoded(preparationCursor{ID: "owner", ActiveInstance: strings.Repeat("x", 257)})),
	} {
		if _, err := decodePreparationCursor(value); err == nil {
			t.Fatal("invalid cursor accepted")
		}
	}
}
