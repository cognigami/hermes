package contracts

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"unicode/utf8"
)

// PreparationInventory contains bounded administrative metadata, never private
// resumable-upload capabilities or scientific artifact contents.
type PreparationInventory struct {
	SchemaVersion int                `json:"schema_version"`
	Owners        []PreparationOwner `json:"owners"`
	NextAfter     string             `json:"next_after,omitempty"`
}

type PreparationOwner struct {
	OwnerID              string              `json:"owner_id"`
	BundleID             string              `json:"bundle_id"`
	BundleDigest         string              `json:"bundle_digest"`
	Phase                string              `json:"phase"`
	InspectionToken      string              `json:"inspection_token"`
	CanRetire            bool                `json:"can_retire"`
	Blocker              string              `json:"blocker,omitempty"`
	Uploads              []PreparationUpload `json:"uploads"`
	DatasetCreateStarted bool                `json:"dataset_create_started"`
	CreateAcknowledged   bool                `json:"create_acknowledged"`
	OperationRevision    int64               `json:"operation_revision"`
	OperationState       string              `json:"operation_state"`
}

type PreparationUpload struct {
	Index         int    `json:"index"`
	Path          string `json:"path"`
	Digest        string `json:"digest"`
	Size          int64  `json:"size"`
	Started       bool   `json:"started"`
	Complete      bool   `json:"complete"`
	HandlePresent bool   `json:"handle_present"`
	Origin        string `json:"origin,omitempty"`
}

type PreparationCancelRequest struct {
	SchemaVersion           int    `json:"schema_version"`
	RequestID               string `json:"request_id"`
	OwnerID                 string `json:"owner_id"`
	ExpectedInspectionToken string `json:"expected_inspection_token"`
	UploadIndex             *int   `json:"upload_index"`
	ExpectedOrigin          string `json:"expected_origin"`
	Reason                  string `json:"reason"`
}

func (r PreparationCancelRequest) Validate() error {
	if !validPreparationRequest(r.SchemaVersion, r.RequestID, r.OwnerID, r.ExpectedInspectionToken, r.Reason) || r.UploadIndex == nil || *r.UploadIndex < 0 {
		return errors.New("invalid preparation upload cancellation request")
	}
	u, err := url.Parse(r.ExpectedOrigin)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Opaque != "" || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return errors.New("explicit HTTPS upload origin required")
	}
	return nil
}

type PreparationCancelResult struct {
	SchemaVersion            int    `json:"schema_version"`
	RequestID                string `json:"request_id"`
	OwnerID                  string `json:"owner_id"`
	UploadIndex              int    `json:"upload_index"`
	UploadDigest             string `json:"upload_digest"`
	Method                   string `json:"method"`
	State                    string `json:"state"`
	HTTPStatus               int    `json:"http_status"`
	CancellationAcknowledged bool   `json:"cancellation_acknowledged"`
	RemoteEffectUncertain    bool   `json:"remote_effect_uncertain"`
	ReasonCode               string `json:"reason_code,omitempty"`
}

type ManagedPreparationStatus struct {
	SchemaVersion    int    `json:"schema_version"`
	Generation       string `json:"generation"`
	Revision         int64  `json:"revision"`
	Closed           bool   `json:"closed"`
	ActiveOperations int    `json:"active_operations"`
	Drained          bool   `json:"drained"`
	Scope            string `json:"scope"`
}

func (s ManagedPreparationStatus) Validate() error {
	if s.SchemaVersion != 1 || !id(s.Generation) || s.Revision < 0 || s.ActiveOperations < 0 || s.Drained != (s.Closed && s.ActiveOperations == 0) || s.Scope != "all_managed_advancement_and_fresh_cpu_seals" {
		return errors.New("invalid managed preparation status")
	}
	return nil
}

type ManagedPreparationControl struct {
	SchemaVersion    int    `json:"schema_version"`
	RequestID        string `json:"request_id"`
	Generation       string `json:"generation"`
	ExpectedRevision int64  `json:"expected_revision"`
	Closed           *bool  `json:"closed"`
}

func (r *ManagedPreparationControl) UnmarshalJSON(data []byte) error {
	type plain ManagedPreparationControl
	var value plain
	if err := Decode(bytes.NewReader(data), &value); err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	if raw, ok := fields["expected_revision"]; !ok || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return errors.New("expected_revision is required")
	}
	result := ManagedPreparationControl(value)
	if err := result.Validate(); err != nil {
		return err
	}
	*r = result
	return nil
}
func (r ManagedPreparationControl) Validate() error {
	if r.SchemaVersion != 1 || !id(r.RequestID) || !id(r.Generation) || r.ExpectedRevision < 0 || r.Closed == nil {
		return errors.New("invalid managed preparation control")
	}
	return nil
}

type PreparationInspection struct {
	SchemaVersion int                      `json:"schema_version"`
	Admission     ManagedPreparationStatus `json:"admission"`
	Owner         PreparationOwner         `json:"owner"`
}

type PreparationRetireRequest struct {
	SchemaVersion           int    `json:"schema_version"`
	RequestID               string `json:"request_id"`
	OwnerID                 string `json:"owner_id"`
	ExpectedInspectionToken string `json:"expected_inspection_token"`
	Reason                  string `json:"reason"`
	ManagedGeneration       string `json:"managed_generation,omitempty"`
	ManagedRevision         *int64 `json:"managed_revision,omitempty"`
}

func (r PreparationRetireRequest) Validate() error {
	if (r.ManagedGeneration != "" || r.ManagedRevision != nil) && (!id(r.ManagedGeneration) || r.ManagedRevision == nil || *r.ManagedRevision < 0) {
		return errors.New("invalid managed preparation retirement fence")
	}
	if !validPreparationRequest(r.SchemaVersion, r.RequestID, r.OwnerID, r.ExpectedInspectionToken, r.Reason) {
		return errors.New("invalid preparation retirement request")
	}
	return nil
}

type PreparationRetireResult struct {
	SchemaVersion  int    `json:"schema_version"`
	RequestID      string `json:"request_id"`
	OwnerID        string `json:"owner_id"`
	BundleID       string `json:"bundle_id"`
	BundleDigest   string `json:"bundle_digest"`
	ClosureReason  string `json:"closure_reason"`
	RetiredMembers int    `json:"retired_members"`
	RefundedUnits  int    `json:"refunded_units"`
}

func validPreparationRequest(schema int, request, owner, token, reason string) bool {
	return version(schema) == nil && id(request) && id(owner) && !strings.ContainsAny(owner, "/\\") && validDigest(token) && len(reason) <= 4096 && strings.TrimSpace(reason) != "" && utf8.ValidString(reason) && !strings.ContainsRune(reason, 0)
}
