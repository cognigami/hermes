package kaggle

import (
	"hermes/internal/contracts"
	"testing"
)

func TestExactPrivateVersionRequired(t *testing.T) {
	good := Ref{Owner: "fake-owner", Slug: "fake-job", Version: 1, Private: true}
	if e := good.Validate(); e != nil {
		t.Fatal(e)
	}
	for _, ref := range []Ref{{Owner: good.Owner, Slug: good.Slug, Private: true}, {Owner: good.Owner, Slug: good.Slug, Version: 1}, {Slug: good.Slug, Version: 1, Private: true}} {
		if ref.Validate() == nil {
			t.Fatal("non-exact/private reference admitted", ref)
		}
	}
	observation := Observation{Execution: good, SubmissionKey: "original", BundleDigest: contracts.Hash([]byte("bundle"))}
	wrong := good
	wrong.Version++
	if observation.Validate(wrong, observation.SubmissionKey, observation.BundleDigest) == nil {
		t.Fatal("latest/different version accepted")
	}
}
func TestOutputPageBoundsAndPaths(t *testing.T) {
	one, zero, negative := int64(1), int64(0), int64(-1)
	for _, size := range []*int64{nil, &zero, &one} {
		entry := OutputEntry{Path: "candidates/one.json", Size: size}
		if e := (OutputPage{Entries: []OutputEntry{entry}, Cursor: "opaque"}).Validate(); e != nil {
			t.Fatal(e)
		}
		if entry.Size != size {
			t.Fatal("unknown length was replaced by a fabricated value")
		}
	}
	for _, page := range []OutputPage{{Entries: []OutputEntry{{Path: "../outside", Size: &one}}}, {Entries: []OutputEntry{{Path: "ok", Size: &negative}}}, {Entries: []OutputEntry{{Path: "ok"}, {Path: "ok"}}}, {Entries: make([]OutputEntry, MaxOutputEntries+1)}} {
		if page.Validate() == nil {
			t.Fatal("invalid page accepted")
		}
	}
}
func TestGenericFailureIsNotQualifiedNonDispatch(t *testing.T) {
	intent := SubmissionIntent{Key: "intent", Stage: StagePlan{Bundle: contracts.FiniteBundleEnvelope{BundleDigest: contracts.Hash([]byte("bundle"))}}}
	unknown := SubmissionResult{Key: intent.Key, BundleDigest: intent.Stage.Bundle.BundleDigest, Disposition: Unknown}
	if e := unknown.Validate(intent); e != nil {
		t.Fatal(e)
	}
	denied := unknown
	denied.Disposition = NotDispatched
	if denied.Validate(intent) == nil {
		t.Fatal("absence without qualification accepted")
	}
	denied.NoDispatchReason = "fake backend confirms original call cannot create any execution"
	if e := denied.Validate(intent); e != nil {
		t.Fatal(e)
	}
	found := unknown
	found.Disposition = Found
	if found.Validate(intent) == nil {
		t.Fatal("empty IDs established creation")
	}
}
