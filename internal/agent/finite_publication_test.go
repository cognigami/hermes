package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"hermes/internal/contracts"
	"os"
	"path/filepath"
	"testing"
)

type compactFixture struct {
	cfg      FiniteConfig
	envelope contracts.FiniteBundleEnvelope
	h        *host
	p        *finitePublication
	o        *finiteOutput
	r        *runner
}

func newCompactFixture(t *testing.T, counts ...int) *compactFixture {
	t.Helper()
	cfg, envelope := kaggleAgentFixture(t)
	if len(counts) > 0 && counts[0] != 1 {
		session := envelope.Bundle.KaggleCPU
		cfg, envelope = finiteAgentFixture(t, counts[0])
		envelope.Bundle.KaggleCPU = session
		envelope.Bundle.RuntimeRefs[0].GOOS = "linux"
		cfg.Runtimes[0].Reference = envelope.Bundle.RuntimeRefs[0]
		cfg.KaggleCPUProfile = &session.Profile
		envelope.BundleDigest, _ = contracts.Digest(envelope.Bundle)
	}
	if e := envelope.Validate(); e != nil {
		t.Fatal(e)
	}
	cfg.PublicationRoot = t.TempDir()
	h, e := openHost(cfg.Config)
	if e != nil {
		t.Fatal(e)
	}
	f := &compactFixture{cfg: cfg, envelope: envelope, h: h}
	t.Cleanup(func() { f.close() })
	if e = h.initializeLocalSpool(); e != nil {
		t.Fatal(e)
	}
	if e = h.installBudget(*envelope.Bundle.Members[0].Work.Budget); e != nil {
		t.Fatal(e)
	}
	profile := envelope.Bundle.KaggleCPU.Profile
	h.admission.kaggleCPU = &profile
	f.p, e = h.openRunPublication(envelope, cfg.PublicationRoot)
	if e != nil {
		t.Fatal(e)
	}
	if e = h.bindKaggleFixedSession(envelope, f.p); e != nil {
		t.Fatal(e)
	}
	for _, member := range envelope.Bundle.Members {
		r, e := h.receive(member.Work)
		if e != nil {
			t.Fatal(e)
		}
		r.j.Finite = &finiteJournal{BundleID: envelope.Bundle.BundleID, BundleDigest: envelope.BundleDigest, ExportRevision: envelope.Bundle.ExportRevision}
		r.j.ReconcileRevision = 1
		r.j.Quiescent = true
		if e = r.save(); e != nil {
			t.Fatal(e)
		}
		h.admission.quiescent(r.j.Work.Assignment.AssignmentID)
		if f.r == nil {
			f.r = r
		}
	}
	f.o, e = newFiniteOutput(context.Background(), h, envelope, f.p)
	if e != nil {
		t.Fatal(e)
	}
	return f
}
func (f *compactFixture) close() {
	if f.o != nil {
		f.o.Close()
		f.o = nil
	}
	if f.p != nil {
		f.p.Close()
		f.p = nil
	}
	if f.h != nil {
		f.h.Close()
		f.h = nil
	}
}
func TestCompactPublisherIsDirectAndSharesOriginalCopyAccounting(t *testing.T) {
	f := newCompactFixture(t)
	if e := f.o.bundle(f.r); e != nil {
		t.Fatal(e)
	}
	payload := []byte("one retained result")
	digest := contracts.Hash(payload)
	if e := f.r.publishBlob(context.Background(), digest, int64(len(payload)), bytes.NewReader(payload)); e != nil {
		t.Fatal(e)
	}
	a := f.r.j.Work.Assignment
	c := contracts.Candidate{SchemaVersion: 1, UnitID: a.Units[0].UnitID, SpecDigest: a.Units[0].SpecDigest, AssignmentID: a.AssignmentID, AttemptID: a.AssignmentID, Outcome: "ok", Files: []contracts.ResultFile{{Path: "result", Artifact: contracts.Artifact{Digest: digest, Size: int64(len(payload)), MediaType: "application/octet-stream"}}}}
	f.r.j.ProcessStarted = true
	f.r.j.Started = []string{c.UnitID}
	f.r.j.Candidates = []contracts.Candidate{c}
	if e := f.r.save(); e != nil {
		t.Fatal(e)
	}
	if e := f.o.candidate(f.r, c); e != nil {
		t.Fatal(e)
	}
	if e := f.o.final(f.r); e != nil {
		t.Fatal(e)
	}
	publicationKey, _ := publicationLedgerKey(f.envelope.BundleDigest, "blobs/"+digest)
	for _, key := range []string{"blob/" + digest, publicationKey} {
		var size int64
		if e := f.h.spool.db.QueryRow("SELECT size FROM spool_files WHERE key=?", key).Scan(&size); e != nil || size != int64(len(payload)) {
			t.Fatal("actual original/publication copy omitted", key, size, e)
		}
	}
	if _, e := os.Stat(filepath.Join(f.cfg.Config.Root, "exchange", f.envelope.Bundle.BundleID)); !os.IsNotExist(e) {
		t.Fatal("external publication also created a private mirror", e)
	}
	for _, name := range []string{"bundle.json", "blobs/" + digest, "candidates", "finals"} {
		if _, e := f.p.fs.Stat(name); e != nil {
			t.Fatal("compact output missing", name, e)
		}
	}
}
func TestCompactDestinationFullKeepsIntentsAndNoExposedBytes(t *testing.T) {
	f := newCompactFixture(t)
	called := false
	f.p.testAvailable = func(path string) (int64, error) {
		called = true
		if path != f.p.path {
			t.Fatal("wrong filesystem free-space check", path)
		}
		return 0, nil
	}
	payload := []byte("new result")
	digest := contracts.Hash(payload)
	if f.o.write(f.r, "blobs/"+digest, int64(len(payload)), bytes.NewReader(payload), digest) == nil || !called {
		t.Fatal("publication free space ignored")
	}
	if _, e := f.p.fs.Stat("blobs/" + digest); !os.IsNotExist(e) {
		t.Fatal("full destination exposed output", e)
	}
	for _, path := range []string{"blobs/" + digest, "pending/" + contracts.Hash([]byte("blobs/"+digest))} {
		key, _ := publicationLedgerKey(f.envelope.BundleDigest, path)
		var size int64
		if e := f.h.spool.db.QueryRow("SELECT size FROM spool_files WHERE key=?", key).Scan(&size); e != nil || size != int64(len(payload)) {
			t.Fatal("failed publication intent lost charge", path, size, e)
		}
	}
}
func TestCompactRootBindingRejectsChangesAndConcurrentOwnership(t *testing.T) {
	f := newCompactFixture(t)
	second, e := openPublicationDirectory(f.h.cfg.Root, f.p.path, f.envelope.BundleDigest)
	if e != nil {
		t.Fatal(e)
	}
	defer second.Close()
	if second.lock(false) == nil {
		t.Fatal("second SDK root acquired same publication directory")
	}
	if _, e = f.h.openRunPublication(f.envelope, ""); e == nil {
		t.Fatal("missing explicit root silently selected internal publication")
	}
	if _, e = f.h.openRunPublication(f.envelope, t.TempDir()); e == nil {
		t.Fatal("same session changed publication root")
	}
	old := f.p.path
	moved := old + "-moved"
	if e = os.Rename(old, moved); e != nil {
		t.Fatal(e)
	}
	defer os.Rename(moved, old)
	if e = f.p.checkPath(); e == nil {
		t.Fatal("moved publication root accepted")
	}
	if e = os.Mkdir(old, 0700); e != nil {
		t.Fatal(e)
	}
	defer os.Remove(old)
	if e = f.p.checkPath(); e == nil {
		t.Fatal("replaced directory reused canonical path without inode identity")
	}
}
func TestCompactLostLedgerAndMissingGuardFailClosed(t *testing.T) {
	f := newCompactFixture(t)
	if e := f.o.bundle(f.r); e != nil {
		t.Fatal(e)
	}
	key, _ := publicationLedgerKey(f.envelope.BundleDigest, publicationGuard)
	before, e := f.h.spool.Snapshot(nil)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = f.h.spool.db.Exec("DELETE FROM spool_files WHERE key=?", key); e != nil {
		t.Fatal(e)
	}
	if f.p.checkLedger(f.h.spool) == nil {
		t.Fatal("lost ledger domain silently rebootstrap private bytes")
	}
	after, e := f.h.spool.Snapshot(nil)
	if e != nil || after.TotalBytes != before.TotalBytes {
		t.Fatal("missing publication domain released retained charges", e)
	}
	if e = f.h.spool.record(context.Background(), key, 0, f.r.j.Work.Assignment.AssignmentID, false); e != nil {
		t.Fatal(e)
	}
	root := f.cfg.Config.Root
	f.close()
	if e = os.Rename(filepath.Join(root, "spool.sqlite"), filepath.Join(root, "spool.saved")); e != nil {
		t.Fatal(e)
	}
	h, e := openHost(f.cfg.Config)
	if e != nil {
		t.Fatal(e)
	}
	defer h.Close()
	if h.requirePublicationLedger() == nil {
		t.Fatal("missing external retained ledger was rebuilt from private root only")
	}
	if e = os.Rename(filepath.Join(root, "spool.saved"), filepath.Join(root, "spool.sqlite")); e != nil {
		t.Fatal(e)
	}
}
func TestCompactGuardOnlyCrashResumesButUsedRootWithoutMarkerCannot(t *testing.T) {
	cfg, envelope := kaggleAgentFixture(t)
	cfg.PublicationRoot = t.TempDir()
	h, e := openHost(cfg.Config)
	if e != nil {
		t.Fatal(e)
	}
	defer h.Close()
	if e = h.initializeLocalSpool(); e != nil {
		t.Fatal(e)
	}
	p, e := h.openRunPublication(envelope, cfg.PublicationRoot)
	if e != nil {
		t.Fatal(e)
	}
	p.Close()
	p, e = h.openRunPublication(envelope, cfg.PublicationRoot)
	if e != nil {
		t.Fatal("guard-only crash prefix cannot resume", e)
	}
	defer p.Close()
	if e = h.bindKaggleFixedSession(envelope, p); e != nil {
		t.Fatal(e)
	}
	if e = os.Remove(filepath.Join(h.cfg.Root, "kaggle-cpu-session.json")); e != nil {
		t.Fatal(e)
	}
	h.inventory.Revision = 1
	if e = h.save(); e != nil {
		t.Fatal(e)
	}
	if _, e = h.openRunPublication(envelope, cfg.PublicationRoot); e == nil {
		t.Fatal("used session adopted missing publication binding")
	}
}
func TestCompactFirstDirectoryRejectsForeignFilesOrGuardData(t *testing.T) {
	for _, kind := range []string{"foreign", "guard-bytes", "guard-directory"} {
		t.Run(kind, func(t *testing.T) {
			cfg, envelope := kaggleAgentFixture(t)
			h, e := openHost(cfg.Config)
			if e != nil {
				t.Fatal(e)
			}
			defer h.Close()
			if e = h.initializeLocalSpool(); e != nil {
				t.Fatal(e)
			}
			dir := t.TempDir()
			switch kind {
			case "foreign":
				e = os.WriteFile(filepath.Join(dir, "foreign"), []byte("not ours"), 0600)
			case "guard-bytes":
				e = os.WriteFile(filepath.Join(dir, publicationGuard), []byte("do not truncate"), 0600)
			case "guard-directory":
				e = os.Mkdir(filepath.Join(dir, publicationGuard), 0700)
			}
			if e != nil {
				t.Fatal(e)
			}
			if p, e := h.openRunPublication(envelope, dir); e == nil {
				p.Close()
				t.Fatal("foreign publication namespace adopted")
			}
			if kind == "guard-bytes" {
				data, e := os.ReadFile(filepath.Join(dir, publicationGuard))
				if e != nil || string(data) != "do not truncate" {
					t.Fatal("foreign guard data truncated", e)
				}
			}
		})
	}
}
func TestCompactAckFromBoundRootPreservesArchiveAndMalformedAtomicity(t *testing.T) {
	f := newCompactFixture(t)
	if e := f.o.bundle(f.r); e != nil {
		t.Fatal(e)
	}
	if e := f.o.final(f.r); e != nil {
		t.Fatal(e)
	}
	f.r.mu.Lock()
	inventory := f.r.finiteInventory()
	f.r.mu.Unlock()
	finalDigest, _ := contracts.Digest(*inventory.Final)
	ack := contracts.FiniteImportAck{SchemaVersion: 1, BundleID: f.envelope.Bundle.BundleID, BundleDigest: f.envelope.BundleDigest, Members: []contracts.FiniteMemberAck{{AssignmentDigest: inventory.AssignmentDigest, FinalDigest: finalDigest}}}
	root := f.cfg.Config.Root
	publicationRoot := f.p.path
	f.close()
	snapshot := func() (int64, int64) {
		h, e := openHost(f.cfg.Config)
		if e != nil {
			t.Fatal(e)
		}
		defer h.Close()
		if e = h.initializeLocalSpool(); e != nil {
			t.Fatal(e)
		}
		s, e := h.spool.Snapshot(nil)
		if e != nil {
			t.Fatal(e)
		}
		return s.TotalBytes, s.Revision
	}
	beforeTotal, beforeRevision := snapshot()
	bad := ack
	bad.Members = append([]contracts.FiniteMemberAck{}, ack.Members...)
	bad.Members[0].RawPublished = []string{contracts.Hash([]byte("unknown"))}
	body, _ := json.Marshal(bad)
	ackPath := filepath.Join(publicationRoot, "ack.json")
	if e := os.WriteFile(ackPath, body, 0600); e != nil {
		t.Fatal(e)
	}
	if ApplyFiniteImportAck(root, bad, ackPath) == nil {
		t.Fatal("malformed publication ACK accepted")
	}
	total, revision := snapshot()
	if total != beforeTotal || revision != beforeRevision {
		t.Fatal("malformed ACK changed guard/accounting before validation")
	}
	body, _ = json.Marshal(ack)
	if e := os.WriteFile(ackPath, body, 0600); e != nil {
		t.Fatal(e)
	}
	if e := ApplyFiniteImportAck(root, ack, ackPath); e != nil {
		t.Fatal(e)
	}
	total, revision = snapshot()
	if e := ApplyFiniteImportAck(root, ack); e != nil {
		t.Fatal("archive ACK replay failed", e)
	}
	againTotal, againRevision := snapshot()
	if total != againTotal || revision != againRevision {
		t.Fatal("publication archive ACK charged twice")
	}
	h, e := openHost(f.cfg.Config)
	if e != nil {
		t.Fatal(e)
	}
	defer h.Close()
	if e = h.initializeLocalSpool(); e != nil {
		t.Fatal(e)
	}
	key, _ := publicationLedgerKey(ack.BundleDigest, "ack.json")
	var size int64
	if e = h.spool.db.QueryRow("SELECT size FROM spool_files WHERE key=?", key).Scan(&size); e != nil || size != int64(len(body)) {
		t.Fatal("publication ACK bytes untracked", size, e)
	}
	if len(h.active) != 0 {
		t.Fatal("genuine final ACK did not archive")
	}
}
