package contracts

import (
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
	OwnerID         string              `json:"owner_id"`
	BundleID        string              `json:"bundle_id"`
	BundleDigest    string              `json:"bundle_digest"`
	Phase           string              `json:"phase"`
	InspectionToken string              `json:"inspection_token"`
	CanRetire       bool                `json:"can_retire"`
	Blocker         string              `json:"blocker,omitempty"`
	Uploads         []PreparationUpload `json:"uploads"`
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

type PreparationRetireRequest struct {
	SchemaVersion           int    `json:"schema_version"`
	RequestID               string `json:"request_id"`
	OwnerID                 string `json:"owner_id"`
	ExpectedInspectionToken string `json:"expected_inspection_token"`
	Reason                  string `json:"reason"`
}

func (r PreparationRetireRequest) Validate() error {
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
