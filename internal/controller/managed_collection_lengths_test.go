package controller

import (
	"bytes"
	"context"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

func ScenarioManagedCollectionOptionalLengthsPreserveBoundsAndBlobAuthority(t *testing.T, constructors HTTPConstructors) {
	for _, kind := range []string{"unknown-valid", "unknown-oversize", "unknown-malformed", "known-mismatch", "known-zero", "unknown-truncated-blob", "unknown-wrong-blob-hash"} {
		t.Run(kind, func(t *testing.T) {
			f := newFiniteFixture(t, constructors)
			_, envelope := mcOwner(t, f)
			p := mcFake()
			root := finiteTestOutput(t, envelope)
			bundle := mcFile(t, p, "bundle.json", encoded(envelope))
			a, blobA := mcCandidate(t, p, root, envelope.Bundle.Members[0])
			b, blobB := mcCandidate(t, p, root, envelope.Bundle.Members[1])
			if blobA == blobB || len(p.files[blobA]) == 0 {
				t.Fatal("fixture requires distinct, nonempty result artifacts")
			}
			bundle.Size, a.Size, b.Size = nil, nil, nil
			switch kind {
			case "unknown-oversize":
				p.files[a.Path] = bytes.Repeat([]byte(" "), contracts.MaxMetadataBytes+1)
			case "unknown-malformed":
				p.files[a.Path] = []byte("{")
			case "known-mismatch":
				a.Size = mcSize(int64(len(p.files[a.Path])) + 1)
			case "known-zero":
				a.Size = mcSize(0)
			case "unknown-truncated-blob":
				p.files[blobA] = p.files[blobA][:len(p.files[blobA])-1]
			case "unknown-wrong-blob-hash":
				bad := append([]byte(nil), p.files[blobA]...)
				bad[0] ^= 0xff
				p.files[blobA] = bad
			}
			// The good sibling precedes the bad one. An error must preserve its
			// ordinary ACK without advancing the opaque page cursor past a failure.
			p.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{bundle, b, a}, Cursor: "next"}}}
			mcReady(t, f.c, p)
			after, err := mcStep(t, f.c, p, f.c.CollectManagedOutputs)
			ack, ackErr := f.c.FiniteAcknowledgment(context.Background(), envelope.BundleDigest)
			wantRaw, wantCursor := 1, ""
			if kind == "unknown-valid" {
				wantRaw, wantCursor = 2, "next"
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil {
				t.Fatal("absent length bypassed metadata or canonical blob verification")
			}
			if ackErr != nil || finiteRawCount(ack) != wantRaw || after.Cursor != wantCursor || after.CollectionComplete {
				t.Fatalf("optional-length progress: owner=%+v ack=%+v err=%v ackErr=%v", after, ack, err, ackErr)
			}
			if p.opens[blobB] != 1 {
				t.Fatal("usable sibling payload was not streamed exactly once")
			}
			if kind != "unknown-valid" && kind != "unknown-truncated-blob" && kind != "unknown-wrong-blob-hash" && p.opens[blobA] != 0 {
				t.Fatal("invalid metadata reached the artifact stream")
			}
			if ingressCount(t, f.c, "owners") != 2 || ingressCount(t, f.c, "allocation_reservations") != 2 || ingressCount(t, f.c, "acceptances") != 0 {
				t.Fatal("raw transport evidence released ownership or fabricated scientific acceptance")
			}
		})
	}
}
