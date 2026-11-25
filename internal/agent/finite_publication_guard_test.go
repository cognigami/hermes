package agent

import (
	"bytes"
	"context"
	"hermes/internal/contracts"
	"os"
	"path/filepath"
	"testing"
)

func TestCompactGuardUnlinkOrReplacementFailsDuringHoldAndResume(t *testing.T) {
	for _, kind := range []string{"unlink", "replace"} {
		t.Run(kind, func(t *testing.T) {
			f := newCompactFixture(t)
			if e := f.o.bundle(f.r); e != nil {
				t.Fatal(e)
			}
			before, e := f.h.spool.Snapshot(nil)
			if e != nil {
				t.Fatal(e)
			}
			guard := filepath.Join(f.p.path, publicationGuard)
			if e = os.Remove(guard); e != nil {
				t.Fatal(e)
			}
			if kind == "replace" {
				if e = os.WriteFile(guard, nil, 0600); e != nil {
					t.Fatal(e)
				}
			}
			if f.p.checkPath() == nil {
				t.Fatal("changed named guard retained old-inode permission")
			}
			if _, e = f.p.availableBytes(); e == nil {
				t.Fatal("guard loss reached publication free-space path")
			}
			if f.o.write(f.r, "blobs/"+contracts.Hash(nil), 0, bytes.NewReader(nil), contracts.Hash(nil)) == nil {
				t.Fatal("changed guard permitted direct publication")
			}
			f.o.Close()
			f.o = nil
			f.p.Close()
			f.p = nil
			if p, e := f.h.openRunPublication(f.envelope, f.cfg.PublicationRoot); e == nil {
				p.Close()
				t.Fatal("bound resume adopted missing/replaced guard")
			}
			ack := contracts.FiniteImportAck{SchemaVersion: 1, BundleID: f.envelope.Bundle.BundleID, BundleDigest: f.envelope.BundleDigest}
			if p, e := f.h.openAckPublication(ack); e == nil {
				p.Close()
				t.Fatal("ACK adopted missing/replaced guard")
			}
			after, e := f.h.spool.Snapshot(nil)
			if e != nil || before.TotalBytes != after.TotalBytes || before.Revision != after.Revision {
				t.Fatal("guard failure released or changed retained charges", e)
			}
			if kind == "unlink" {
				if _, e = os.Lstat(guard); !os.IsNotExist(e) {
					t.Fatal("bound resume recreated missing guard", e)
				}
			}
		})
	}
}
func TestCompactFirstGuardExcludesOtherPrivateRoots(t *testing.T) {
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
	p, e := h.openRunPublication(envelope, dir)
	if e != nil {
		t.Fatal(e)
	}
	defer p.Close()
	other := cfg.Config
	other.Root = t.TempDir()
	second, e := openHost(other)
	if e != nil {
		t.Fatal(e)
	}
	defer second.Close()
	if e = second.initializeLocalSpool(); e != nil {
		t.Fatal(e)
	}
	if competing, e := second.openRunPublication(envelope, dir); e == nil {
		competing.Close()
		t.Fatal("two private host roots acquired one guard-only destination")
	}
}
func TestCompactRootPhysicalAliasesAndNativeSelectionFailClosed(t *testing.T) {
	f := newCompactFixture(t)
	link := filepath.Join(t.TempDir(), "alias")
	if e := os.Symlink(f.p.path, link); e != nil {
		t.Fatal(e)
	}
	if p, e := openPublicationDirectory(f.h.cfg.Root, link, f.envelope.BundleDigest); e == nil {
		p.Close()
		t.Fatal("symlink publication root accepted")
	}
	nested := filepath.Join(f.h.cfg.Root, "nested")
	if e := os.Mkdir(nested, 0700); e != nil {
		t.Fatal(e)
	}
	if p, e := openPublicationDirectory(f.h.cfg.Root, nested, f.envelope.BundleDigest); e == nil {
		p.Close()
		t.Fatal("private-root child became saved publication")
	}
	nativeCfg, native := finiteAgentFixture(t, 1)
	nativeCfg.PublicationRoot = t.TempDir()
	if RunFinite(context.Background(), nativeCfg, native) == nil {
		t.Fatal("native mode accepted explicit external publication")
	}
	entries, e := os.ReadDir(nativeCfg.Config.Root)
	if e != nil || len(entries) != 0 {
		t.Fatal("native external rejection mutated private root", e)
	}
}
