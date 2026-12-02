package operatoractions

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

func TestDownloadReasonReplayPreservesFirstAdvisoryReasonBothOrders(t *testing.T) {
	for _, first := range []string{"operator_requested", "collection_http429"} {
		t.Run(first, func(t *testing.T) {
			path := filepath.Join(privateTestDir(t), "actions.json")
			a := testAction(false)
			a.ReasonCode = first
			a.HumanState = "downloaded"
			if err := Add(path, a); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			incoming := a
			incoming.HumanState = "outstanding"
			if first == "operator_requested" {
				incoming.ReasonCode = "collection_http429"
			} else {
				incoming.ReasonCode = "operator_requested"
			}
			if err = Add(path, incoming); err != nil {
				t.Fatal("advisory reason difference conflicted", err)
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatal("advisory replay rewrote first reason/human state")
			}
			afterInfo, err := os.Stat(path)
			if err != nil || !os.SameFile(info, afterInfo) {
				t.Fatal("advisory replay replaced file")
			}
			for _, kind := range []string{"destination", "source", "unknown-reason"} {
				changed := incoming
				switch kind {
				case "destination":
					changed.Destination = "/private/other"
				case "source":
					changed.PreparedSourceDigest = strings.Repeat("c", 64)
				case "unknown-reason":
					changed.ReasonCode = "inferred"
				}
				if err = Add(path, changed); err == nil {
					t.Fatal("reason compatibility allowed real binding conflict or invalid reason")
				}
			}
			var decoded contracts.DownloadActions
			if err = json.Unmarshal(after, &decoded); err != nil || decoded.Actions[0].ReasonCode != first || decoded.Actions[0].HumanState != "downloaded" {
				t.Fatal("first advisory record was not retained")
			}
		})
	}
}
