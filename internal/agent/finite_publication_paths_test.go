package agent

import (
	"context"
	"hermes/internal/contracts"
	"path/filepath"
	"strings"
	"testing"
)

func TestCompactPublicationCanonicalPathsMustBeDisjoint(t *testing.T) {
	for _, input := range []struct{ private, publication string }{{"relative", "/saved"}, {"/private", "relative"}, {"/private", "/private"}, {"/private", "/private/outputs"}, {"/private/host", "/private"}, {"/private/../state", "/saved"}, {"/private", "/saved/../private"}, {"/", "/saved"}} {
		if validatePublicationPaths(input.private, input.publication) == nil {
			t.Fatal("private state could be published or alias compact scope", input)
		}
	}
	for _, input := range []struct{ private, publication string }{{"/private/host", "/saved/compact"}, {"/host", "/host-output"}} {
		if e := validatePublicationPaths(input.private, input.publication); e != nil {
			t.Fatal("disjoint canonical paths rejected", e)
		}
	}
}
func TestCompactPublicationLedgerDomainCannotAliasPrivatePaths(t *testing.T) {
	digest := contracts.Hash([]byte("sealed-bundle"))
	for _, relative := range []string{"bundle.json", "blobs/" + digest, "candidates/" + digest + ".json", "finals/" + digest + ".json", "ack.json", ".hermes-publication.lock"} {
		key, e := publicationLedgerKey(digest, relative)
		if e != nil {
			t.Fatal(e)
		}
		for _, private := range []string{spoolKey(relative), spoolKey(filepath.Join("exchange", "bundle", relative)), "blob/" + digest, "work/" + relative} {
			if key == private {
				t.Fatal("external publication key aliases private bytes", key)
			}
		}
		other, e := publicationLedgerKey(contracts.Hash([]byte("other-bundle")), relative)
		if e != nil || key == other {
			t.Fatal("different fixed batches share publication keys", e)
		}
	}
	for _, relative := range []string{"", "../escape", "/absolute", "a/../b", `a\b`} {
		if _, e := publicationLedgerKey(digest, relative); e == nil {
			t.Fatal("unsafe publication path accepted", relative)
		}
	}
	if _, e := publicationLedgerKey(strings.Repeat("X", 64), "bundle.json"); e == nil {
		t.Fatal("noncanonical digest accepted")
	}
}
func TestCompactPublicationIntentsUseExistingCachedAggregateAndFirstOwner(t *testing.T) {
	h, r, _ := finiteOutputFixture(t)
	ctx := context.Background()
	owner := r.j.Work.Assignment.AssignmentID
	before, e := h.spool.Snapshot([]string{owner})
	if e != nil {
		t.Fatal(e)
	}
	digest := contracts.Hash([]byte("same blob two physical copies"))
	key, e := publicationLedgerKey(contracts.Hash([]byte("bundle")), "blobs/"+digest)
	if e != nil {
		t.Fatal(e)
	}
	if e = h.spool.record(ctx, "blob/"+digest, 100, owner, false); e != nil {
		t.Fatal(e)
	}
	if e = h.spool.record(ctx, key, 100, owner, false); e != nil {
		t.Fatal(e)
	}
	after, e := h.spool.Snapshot([]string{owner})
	if e != nil || after.TotalBytes-before.TotalBytes != 200 || after.OwnedBytes[owner]-before.OwnedBytes[owner] != 200 {
		t.Fatal("publication intent escaped common accounting or digest dedup erased physical copy", before, after, e)
	}
	if e = h.spool.record(ctx, key, 100, "other-owner", false); e != nil {
		t.Fatal(e)
	}
	repeated, e := h.spool.Snapshot([]string{owner})
	if e != nil || repeated.TotalBytes != after.TotalBytes || repeated.Revision != after.Revision || repeated.OwnedBytes[owner] != after.OwnedBytes[owner] {
		t.Fatal("replay double charged or changed first owner", e)
	}
	closed, e := h.spool.Snapshot(nil)
	if e != nil || closed.ClosedBytes != closed.TotalBytes {
		t.Fatal("publication retention disappeared on owner retirement", closed, e)
	}
	if e = h.spool.record(ctx, key, 128<<20, owner, false); e != nil {
		t.Fatal(e)
	}
	if admitted, e := h.admission.try(owner); e != nil || admitted {
		t.Fatal("external publication bytes bypassed existing approved host aggregate", admitted, e)
	}
}
