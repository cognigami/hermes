package agent

import (
	"bytes"
	"encoding/json"
	"hermes/internal/contracts"
	"os"
	"path/filepath"
	"testing"
)

func TestCompactMaximumIntentCannotBorrowBeforeDurableShrink(t *testing.T) {
	for _, kind := range []string{"destination", "pending"} {
		t.Run(kind, func(t *testing.T) {
			f := newCompactFixture(t)
			path := "finals/replacement.json"
			pending := "pending/" + contracts.Hash([]byte(path))
			oldPath := path
			if kind == "pending" {
				oldPath = pending
			}
			old := bytes.Repeat([]byte("x"), 32<<10)
			if e := f.p.fs.WriteFile(oldPath, old, 0600); e != nil {
				t.Fatal(e)
			}
			priorCharge := int64(len(old)) + 4096
			if e := f.o.record(f.r, oldPath, priorCharge); e != nil {
				t.Fatal(e)
			}
			extra := "pending/retained"
			file, e := f.p.fs.OpenFile(extra, os.O_CREATE|os.O_WRONLY, 0600)
			if e != nil {
				t.Fatal(e)
			}
			spoolBytes := f.r.j.Work.Assignment.Allocation.Resources.SpoolBytes
			if e = file.Truncate(spoolBytes); e != nil {
				t.Fatal(e)
			}
			file.Close()
			if e = f.o.record(f.r, extra, spoolBytes); e != nil {
				t.Fatal(e)
			}
			id := f.r.j.Work.Assignment.AssignmentID
			snapshot, e := f.h.spool.Snapshot([]string{id})
			if e != nil {
				t.Fatal(e)
			}
			entry := f.h.admission.entries[id]
			entry.issued.Approval.Limits.SpoolBytes = entry.issued.Approval.Baseline.SpoolBytes + snapshot.OwnedBytes[id] - 1
			f.h.admission.entries[id] = entry
			body := []byte("short metadata")
			if e = f.o.write(f.r, path, int64(len(body)), bytes.NewReader(body), contracts.Hash(body)); e == nil {
				t.Fatal("shorter publication borrowed old charged/physical capacity")
			}
			info, e := f.p.fs.Stat(oldPath)
			if e != nil || info.Size() != int64(len(old)) {
				t.Fatal("denial truncated retained physical bytes", e)
			}
			key, _ := publicationLedgerKey(f.envelope.BundleDigest, oldPath)
			var charged int64
			if e = f.h.spool.db.QueryRow("SELECT size FROM spool_files WHERE key=?", key).Scan(&charged); e != nil || charged < priorCharge {
				t.Fatal("prior larger intent shrank before durable replacement", charged, e)
			}
			entry.issued.Approval.Limits.SpoolBytes = 64 << 20
			f.h.admission.entries[id] = entry
			if e = f.o.write(f.r, path, int64(len(body)), bytes.NewReader(body), contracts.Hash(body)); e != nil {
				t.Fatal(e)
			}
			for _, want := range []struct {
				path string
				size int64
			}{{path, int64(len(body))}, {pending, 0}} {
				key, _ = publicationLedgerKey(f.envelope.BundleDigest, want.path)
				if e = f.h.spool.db.QueryRow("SELECT size FROM spool_files WHERE key=?", key).Scan(&charged); e != nil || charged != want.size {
					t.Fatal("durable publication did not establish exact smaller charge", want, charged, e)
				}
			}
		})
	}
}
func TestCompactMalformedLaterAckDoesNotMutateEarlierMemberOrLedger(t *testing.T) {
	f := newCompactFixture(t, 2)
	if e := f.o.bundle(f.r); e != nil {
		t.Fatal(e)
	}
	ack := contracts.FiniteImportAck{SchemaVersion: 1, BundleID: f.envelope.Bundle.BundleID, BundleDigest: f.envelope.BundleDigest}
	originalJournals := map[string][]byte{}
	for _, member := range f.envelope.Bundle.Members {
		r := f.h.active[member.Work.Assignment.AssignmentID]
		if e := f.o.final(r); e != nil {
			t.Fatal(e)
		}
		inventory := r.finiteInventory()
		digest, _ := contracts.Digest(*inventory.Final)
		ack.Members = append(ack.Members, contracts.FiniteMemberAck{AssignmentDigest: inventory.AssignmentDigest, FinalDigest: digest})
		originalJournals[r.j.Work.Assignment.AssignmentID], _ = json.Marshal(r.j)
	}
	ack.Members[1].RawPublished = []string{contracts.Hash([]byte("foreign-candidate"))}
	body, _ := json.Marshal(ack)
	ackPath := filepath.Join(f.p.path, "ack.json")
	if e := os.WriteFile(ackPath, body, 0600); e != nil {
		t.Fatal(e)
	}
	before, e := f.h.spool.Snapshot(nil)
	if e != nil {
		t.Fatal(e)
	}
	root := f.cfg.Config.Root
	activeBefore, e := os.ReadFile(filepath.Join(root, "active.json"))
	if e != nil {
		t.Fatal(e)
	}
	markerBefore, e := os.ReadFile(filepath.Join(root, "kaggle-cpu-session.json"))
	if e != nil {
		t.Fatal(e)
	}
	f.close()
	if ApplyFiniteImportAck(root, ack, ackPath) == nil {
		t.Fatal("malformed later ACK accepted")
	}
	h, e := openHost(f.cfg.Config)
	if e != nil {
		t.Fatal(e)
	}
	defer h.Close()
	if e = h.initializeLocalSpool(); e != nil {
		t.Fatal(e)
	}
	after, e := h.spool.Snapshot(nil)
	if e != nil || before.TotalBytes != after.TotalBytes || before.Revision != after.Revision {
		t.Fatal("later malformed member changed publication accounting", before, after, e)
	}
	if len(h.active) != len(originalJournals) {
		t.Fatal("earlier valid member retired before full ACK validation")
	}
	for id, prior := range originalJournals {
		current, _ := json.Marshal(h.active[id].j)
		if !bytes.Equal(prior, current) {
			t.Fatal("earlier journal mutated before later ACK rejection", id)
		}
	}
	activeAfter, _ := os.ReadFile(filepath.Join(root, "active.json"))
	markerAfter, _ := os.ReadFile(filepath.Join(root, "kaggle-cpu-session.json"))
	if !bytes.Equal(activeBefore, activeAfter) || !bytes.Equal(markerBefore, markerAfter) {
		t.Fatal("malformed later ACK changed index or binding marker")
	}
}
