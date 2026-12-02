package contracts

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
)

// DownloadActions is one local advisory action file. The legacy Go names and
// download wire remain unchanged. Records confer no execution, retention,
// acceptance or external-session release authority.
type DownloadActions struct {
	SchemaVersion int              `json:"schema_version"`
	Actions       []DownloadAction `json:"actions"`
}
type DownloadAction struct {
	ID                   string   `json:"id"`
	Kind                 string   `json:"kind"`
	OwnerID              string   `json:"owner_id"`
	BundleID             string   `json:"bundle_id"`
	BundleDigest         string   `json:"bundle_digest"`
	PreparedSourceDigest string   `json:"prepared_source_digest"`
	ExecutionOwner       string   `json:"execution_owner"`
	ExecutionSlug        string   `json:"execution_slug"`
	ExecutionVersion     int64    `json:"execution_version"`
	ExecutionPrivate     bool     `json:"execution_private"`
	NotebookURL          string   `json:"notebook_url"`
	Destination          string   `json:"destination"`
	InventoryKnown       *bool    `json:"inventory_known"`
	NeededOutputs        []string `json:"needed_outputs"`
	ReasonCode           string   `json:"reason_code"`
	HumanState           string   `json:"human_state"`
}

// MarshalJSON preserves the download wire, including its explicit unknown
// inventory. Cancellation has no destination or output-inventory fields.
func (a DownloadAction) MarshalJSON() ([]byte, error) {
	type wire DownloadAction
	if a.Kind != "manual_cancel_execution" {
		return json.Marshal(wire(a))
	}
	return json.Marshal(struct {
		wire
		Destination    *string   `json:"destination,omitempty"`
		InventoryKnown *bool     `json:"inventory_known,omitempty"`
		NeededOutputs  *[]string `json:"needed_outputs,omitempty"`
	}{wire: wire(a)})
}

func downloadPageComponent(s string) bool {
	if s == "" || len(s) > 256 {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}
func SavedOutputsPage(owner, slug string) (string, error) {
	if !downloadPageComponent(owner) || !downloadPageComponent(slug) {
		return "", errors.New("unsafe saved-output page identity")
	}
	return "https://www.kaggle.com/code/" + owner + "/" + slug, nil
}
func (a DownloadAction) Identity() string {
	value := struct {
		OwnerID, BundleDigest, ExecutionOwner, ExecutionSlug string
		ExecutionVersion                                     int64
		ExecutionPrivate                                     bool
	}{a.OwnerID, a.BundleDigest, a.ExecutionOwner, a.ExecutionSlug, a.ExecutionVersion, a.ExecutionPrivate}
	digest, _ := Digest(value)
	if a.Kind == "manual_cancel_execution" {
		return "cancel-" + digest
	}
	return "download-" + digest
}
func (a DownloadAction) Validate() error {
	page, err := SavedOutputsPage(a.ExecutionOwner, a.ExecutionSlug)
	if err != nil {
		return err
	}
	if a.ID != a.Identity() || a.OwnerID == "" || len(a.OwnerID) > 256 || a.BundleID == "" || len(a.BundleID) > 256 || !validDigest(a.BundleDigest) || !validDigest(a.PreparedSourceDigest) || a.ExecutionVersion < 1 || !a.ExecutionPrivate || a.NotebookURL != page {
		return errors.New("invalid local action identity")
	}
	switch a.Kind {
	case "manual_saved_outputs":
		if !filepath.IsAbs(a.Destination) || filepath.Clean(a.Destination) != a.Destination || strings.ContainsAny(a.Destination, "\x00\r\n") || a.InventoryKnown == nil || *a.InventoryKnown || a.NeededOutputs != nil || (a.ReasonCode != "operator_requested" && a.ReasonCode != "collection_http429") {
			return errors.New("invalid manual saved-output action")
		}
		if a.HumanState != "outstanding" && a.HumanState != "downloaded" && a.HumanState != "resolved" {
			return errors.New("invalid advisory download state")
		}
	case "manual_cancel_execution":
		if a.Destination != "" || a.InventoryKnown != nil || a.NeededOutputs != nil || a.ReasonCode != "all_members_redundant" {
			return errors.New("invalid manual cancellation action")
		}
		if a.HumanState != "outstanding" && a.HumanState != "cancel_requested" && a.HumanState != "resolved" {
			return errors.New("invalid advisory cancellation state")
		}
	default:
		return errors.New("unknown local action kind")
	}
	return nil
}
func (f DownloadActions) Validate() error {
	if f.SchemaVersion != Version || f.Actions == nil {
		return errors.New("invalid download-action file")
	}
	seen := map[string]bool{}
	for _, a := range f.Actions {
		if err := a.Validate(); err != nil {
			return err
		}
		if seen[a.ID] {
			return errors.New("duplicate download action")
		}
		seen[a.ID] = true
	}
	return nil
}
