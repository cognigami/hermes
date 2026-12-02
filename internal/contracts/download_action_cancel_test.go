package contracts

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func actionContractFixture(kind string) DownloadAction {
	unknown := false
	a := DownloadAction{Kind: kind, OwnerID: "managed-example", BundleID: "original-bundle", BundleDigest: strings.Repeat("a", 64), PreparedSourceDigest: strings.Repeat("b", 64), ExecutionOwner: "example-owner", ExecutionSlug: "example-notebook", ExecutionVersion: 7, ExecutionPrivate: true, NotebookURL: "https://www.kaggle.com/code/example-owner/example-notebook", ReasonCode: "operator_requested", HumanState: "outstanding", Destination: "/private/downloads", InventoryKnown: &unknown}
	if kind == "manual_cancel_execution" {
		a.Destination = ""
		a.InventoryKnown = nil
		a.ReasonCode = "all_members_redundant"
	}
	a.ID = a.Identity()
	return a
}
func TestLocalActionsPreserveDownloadWireAndSeparateCancellation(t *testing.T) {
	download := actionContractFixture("manual_saved_outputs")
	// This is the original identity preimage, independent of the action marshaler.
	legacyPreimage := fmt.Sprintf(`{"OwnerID":"managed-example","BundleDigest":"%s","ExecutionOwner":"example-owner","ExecutionSlug":"example-notebook","ExecutionVersion":7,"ExecutionPrivate":true}`, download.BundleDigest)
	digest := sha256.Sum256([]byte(legacyPreimage))
	if download.ID != "download-"+hex.EncodeToString(digest[:]) {
		t.Fatal("legacy download identity changed")
	}
	oldWire := fmt.Sprintf(`{"id":"%s","kind":"manual_saved_outputs","owner_id":"managed-example","bundle_id":"original-bundle","bundle_digest":"%s","prepared_source_digest":"%s","execution_owner":"example-owner","execution_slug":"example-notebook","execution_version":7,"execution_private":true,"notebook_url":"https://www.kaggle.com/code/example-owner/example-notebook","destination":"/private/downloads","inventory_known":false,"needed_outputs":null,"reason_code":"operator_requested","human_state":"outstanding"}`, download.ID, download.BundleDigest, download.PreparedSourceDigest)
	body, err := json.Marshal(download)
	if err != nil || !bytes.Equal(body, []byte(oldWire)) {
		t.Fatal("legacy download wire changed")
	}
	cancel := actionContractFixture("manual_cancel_execution")
	if err = cancel.Validate(); err != nil {
		t.Fatal(err)
	}
	if cancel.ID != "cancel-"+strings.TrimPrefix(download.ID, "download-") {
		t.Fatal("cancel identity collided with or changed legacy scope")
	}
	body, err = json.Marshal(cancel)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(body, &fields); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"destination", "inventory_known", "needed_outputs"} {
		if _, ok := fields[key]; ok {
			t.Fatal("cancellation fabricated download fields")
		}
	}
	aggregate := DownloadActions{SchemaVersion: 1, Actions: []DownloadAction{download, cancel}}
	body, err = json.Marshal(aggregate)
	if err != nil {
		t.Fatal(err)
	}
	var decoded DownloadActions
	if err = Decode(bytes.NewReader(body), &decoded); err != nil || decoded.Validate() != nil || len(decoded.Actions) != 2 {
		t.Fatal("mixed aggregate did not round trip")
	}
	for _, state := range []string{"outstanding", "cancel_requested", "resolved"} {
		a := cancel
		a.HumanState = state
		if a.Validate() != nil || a.Identity() != cancel.ID {
			t.Fatal("advisory cancellation state changed identity")
		}
	}
}
func TestCancellationActionRequiresExactPrivateIdentityAndNoInventedFields(t *testing.T) {
	original := actionContractFixture("manual_cancel_execution")
	for _, tc := range []struct {
		name   string
		change func(*DownloadAction)
	}{
		{"kind", func(a *DownloadAction) { a.Kind = "cancel" }},
		{"reason", func(a *DownloadAction) { a.ReasonCode = "operator_requested" }},
		{"version", func(a *DownloadAction) { a.ExecutionVersion = 0; a.ID = a.Identity() }},
		{"public", func(a *DownloadAction) { a.ExecutionPrivate = false; a.ID = a.Identity() }},
		{"source", func(a *DownloadAction) { a.PreparedSourceDigest = "unknown" }},
		{"bundle", func(a *DownloadAction) { a.BundleDigest = "unknown"; a.ID = a.Identity() }},
		{"owner", func(a *DownloadAction) { a.OwnerID = ""; a.ID = a.Identity() }},
		{"unsafe-page-identity", func(a *DownloadAction) { a.ExecutionSlug = "wrong/path"; a.ID = a.Identity() }},
		{"page-query", func(a *DownloadAction) { a.NotebookURL += "?opaque=untrusted" }},
		{"page-path", func(a *DownloadAction) { a.NotebookURL += "/untrusted" }},
		{"destination", func(a *DownloadAction) { a.Destination = "/private/downloads" }},
		{"inventory", func(a *DownloadAction) { unknown := false; a.InventoryKnown = &unknown }},
		{"outputs", func(a *DownloadAction) { a.NeededOutputs = []string{} }},
		{"human-proof", func(a *DownloadAction) { a.HumanState = "terminal" }},
		{"download-state", func(a *DownloadAction) { a.HumanState = "downloaded" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := original
			tc.change(&a)
			if a.Validate() == nil {
				t.Fatal("invalid cancellation action accepted")
			}
		})
	}
	download := actionContractFixture("manual_saved_outputs")
	download.HumanState = "cancel_requested"
	if download.Validate() == nil {
		t.Fatal("download accepted cancellation-only advisory state")
	}
}
