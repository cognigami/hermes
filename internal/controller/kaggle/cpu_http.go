package kaggle

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hermes/internal/contracts"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

const CPUHTTPProtocol = "cpu-http-protocol"
const MaxPreparedSourceBytes = 1 << 20

var ErrAttachmentUnverified = errors.New("exact input attachment not locally provisioned/qualified")
var ErrSubmissionUnresolved = errors.New("submission remains ambiguous; no repush permitted")
var ErrCursorExpired = errors.New("transient output cursor expired; restart listing preserving verified ACK prefix")
var ErrCPUCapacityRefused = errors.New("CPU execution was positively refused; original attempt retained with capacity cooldown")

// ProvisionedCPUInput is immutable UPFRONT local deployment authority, not an
// API readiness observation. It must cover the exact permitted bundle inventory.
type ProvisionedCPUInput struct {
	Ref           Ref
	BundleDigest  string
	ProfileDigest string
	Inventory     []contracts.Artifact
}
type CPUSourceBinding struct {
	SubmissionKey            string `json:"submission_key"`
	BundleDigest             string `json:"bundle_digest"`
	ProfileDigest            string `json:"profile_digest"`
	InputManifestDigest      string `json:"input_manifest_digest"`
	Input                    Ref    `json:"input"`
	PublicationPrefix        string `json:"publication_prefix"`
	MemoryDiagnosticsVersion int    `json:"memory_diagnostics_version,omitempty"`
}
type PreparedSource struct {
	Text    string
	SHA256  string
	Binding CPUSourceBinding
}

// BindCPUPreparedSource is the one source-stamp encoding shared by the pure
// trusted renderer and protocol validation. It is not a remote code API.
func BindCPUPreparedSource(binding CPUSourceBinding, body string) (PreparedSource, error) {
	if binding.MemoryDiagnosticsVersion != 0 && binding.MemoryDiagnosticsVersion != contracts.MemoryDiagnosticsVersion {
		return PreparedSource{}, errors.New("unsupported memory diagnostics version")
	}
	if !cpuCanonicalPrefix(binding.PublicationPrefix) {
		return PreparedSource{}, errors.New("canonical nonempty compact publication prefix required")
	}
	b, e := json.Marshal(binding)
	if e != nil {
		return PreparedSource{}, e
	}
	text := "# hermes-cpu-source " + base64.StdEncoding.EncodeToString(b) + "\n" + body
	if len(text) > MaxPreparedSourceBytes {
		return PreparedSource{}, errors.New("prepared source exceeds bound")
	}
	return PreparedSource{Text: text, SHA256: contracts.Hash([]byte(text)), Binding: binding}, nil
}

// CPUOutputPrefix derives the single saved-root-relative namespace from the
// renderer's trusted canonical roots. It never guesses a provider path.
func CPUOutputPrefix(savedRoot, publicationRoot string) (string, error) {
	if !path.IsAbs(savedRoot) || !path.IsAbs(publicationRoot) || path.Clean(savedRoot) != savedRoot || path.Clean(publicationRoot) != publicationRoot || savedRoot == "/" || !strings.HasPrefix(publicationRoot, savedRoot+"/") {
		return "", errors.New("compact publication root must be canonical strict child")
	}
	prefix := strings.TrimPrefix(publicationRoot, savedRoot+"/")
	if !cpuCanonicalPrefix(prefix) {
		return "", errors.New("invalid compact publication prefix")
	}
	return prefix, nil
}
func cpuCanonicalPrefix(prefix string) bool {
	return prefix != "" && contracts.ValidPath(prefix) && path.Clean(prefix) == prefix
}
func cpuDigest(value string) bool {
	b, e := hex.DecodeString(value)
	return e == nil && len(b) == 32 && strings.ToLower(value) == value
}
func cpuLogicalOutput(name string) bool {
	if !contracts.ValidPath(name) || path.Clean(name) != name {
		return false
	}
	if name == "bundle.json" {
		return true
	}
	kind, base, ok := strings.Cut(name, "/")
	if !ok || strings.Contains(base, "/") {
		return false
	}
	switch kind {
	case "blobs":
		return cpuDigest(base)
	case "candidates", "finals":
		return strings.HasSuffix(base, ".json") && cpuDigest(strings.TrimSuffix(base, ".json"))
	}
	return false
}

// Frozen SDK finite_output.go writes pending/ + Hash(logicalPath), retaining
// zero/nonzero interrupted copies. Neither exact pending names nor the exact
// publication lock is a result dependency. Unknown length is not zero-byte
// evidence; a supplied nonzero lock length still fails ordinary path validation.
func cpuHousekeeping(name string, size *int64) bool {
	if size != nil && *size < 0 {
		return false
	}
	return name == ".hermes-publication.lock" && (size == nil || *size == 0) || strings.HasPrefix(name, "pending/") && cpuDigest(strings.TrimPrefix(name, "pending/"))
}

// ParseCPUPreparedSource recovers the exact immutable stamped source retained
// in the existing artifact catalog; it never re-renders changed deployment data.
func ParseCPUPreparedSource(text string) (PreparedSource, error) {
	if len(text) > MaxPreparedSourceBytes || !utf8.ValidString(text) {
		return PreparedSource{}, errors.New("invalid retained prepared source")
	}
	line, _, ok := strings.Cut(text, "\n")
	const prefix = "# hermes-cpu-source "
	if !ok || !strings.HasPrefix(line, prefix) {
		return PreparedSource{}, errors.New("missing source stamp")
	}
	b, e := base64.StdEncoding.DecodeString(strings.TrimPrefix(line, prefix))
	if e != nil {
		return PreparedSource{}, e
	}
	var binding CPUSourceBinding
	if e = contracts.Decode(bytes.NewReader(b), &binding); e != nil {
		return PreparedSource{}, e
	}
	if !cpuCanonicalPrefix(binding.PublicationPrefix) {
		return PreparedSource{}, errors.New("invalid retained publication prefix")
	}
	if binding.MemoryDiagnosticsVersion != 0 && binding.MemoryDiagnosticsVersion != contracts.MemoryDiagnosticsVersion {
		return PreparedSource{}, errors.New("unsupported retained memory diagnostics version")
	}
	return PreparedSource{Text: text, SHA256: contracts.Hash([]byte(text)), Binding: binding}, nil
}
func (p *CPUHTTP) ValidatePreparedIntent(intent SubmissionIntent) error { return p.source(intent) }
func CPUInputBinding(plan StagePlan, input ProvisionedCPUInput, key string) (CPUSourceBinding, error) {
	var b CPUSourceBinding
	if e := ValidateCPUStagePlan(plan); e != nil {
		return b, e
	}
	if e := input.Ref.Validate(); e != nil {
		return b, e
	}
	profile, _ := contracts.Digest(plan.Bundle.Bundle.KaggleCPU.Profile)
	if input.BundleDigest != plan.Bundle.BundleDigest || input.ProfileDigest != profile {
		return b, ErrAttachmentUnverified
	}
	expected := map[string]contracts.Artifact{}
	for _, a := range plan.Bundle.Bundle.Blobs {
		expected[a.Digest] = a
	}
	if len(input.Inventory) != len(expected) {
		return b, ErrAttachmentUnverified
	}
	seen := map[string]bool{}
	for _, a := range input.Inventory {
		if prior, ok := expected[a.Digest]; !ok || prior != a || seen[a.Digest] {
			return b, ErrAttachmentUnverified
		}
		seen[a.Digest] = true
	}
	digest, _ := contracts.Digest(input.Inventory)
	return CPUSourceBinding{SubmissionKey: key, BundleDigest: input.BundleDigest, ProfileDigest: profile, InputManifestDigest: digest, Input: input.Ref}, nil
}
func ValidateCPUStagePlan(plan StagePlan) error {
	if e := plan.ValidateShape(); e != nil {
		return e
	}
	if plan.Bundle.Bundle.KaggleCPU == nil {
		return errors.New("CPU protocol requires explicit sealed Kaggle CPU authority")
	}
	if plan.WorkersPerSession > plan.Bundle.Bundle.Members[0].Work.Budget.Approval.MaxAssignments {
		return errors.New("CPU process concurrency exceeds issued approval")
	}
	return plan.Bundle.Bundle.KaggleCPU.ValidateForBundle(plan.Bundle.Bundle)
}
func ValidateCPUSubmission(intent SubmissionIntent) error {
	if e := intent.ValidateShape(); e != nil {
		return e
	}
	return ValidateCPUStagePlan(intent.Stage)
}

// CPUHTTPConfig has no defaults, environment lookup, installed CLI, credentials
// discovery or owner registry. KnownExecution is an exact durable caller hint,
// never a latest-version guess after a lost Save response.
type CPUHTTPConfig struct {
	Endpoint                string
	Client                  *http.Client
	Authorize               func(*http.Request) error
	QualifiedInput          *ProvisionedCPUInput
	InputStaging            *CPUInputStagingConfig
	Source                  PreparedSource
	MaxSourceBytes          int
	Owner                   string
	Slug                    string
	Internet                bool
	KnownExecution          *Ref
	DownloadOrigins         []string
	MaxOutputBytes          int64
	CapacityRefusalCooldown time.Duration // Zero disables the narrow no-execution policy.
}

type CPUHTTP struct {
	cfg            CPUHTTPConfig
	client         *http.Client
	origin         string
	downloads      map[string]bool
	inputStageUsed atomic.Bool
}
type CPUHTTPError struct {
	Status     int
	RetryAfter time.Duration
	// Only an actual non-success HTTP response may supply this decode cause.
	// It remains remote response data, not an independent local/DB failure.
	bodyError error
}

func (e *CPUHTTPError) Error() string { return fmt.Sprintf("Kaggle CPU protocol HTTP %d", e.Status) }
func (e *CPUHTTPError) Unwrap() error { return e.bodyError }

// Error text must never expose capability-bearing URLs or response fields.
// Structured causes remain available for classification, never for logging.
type cpuTransportError struct {
	operation string
	cause     error
}

func (e *cpuTransportError) Error() string { return e.operation }
func (e *cpuTransportError) Unwrap() error { return e.cause }

// CPUResponseReadError marks actual HTTP body read failures or direct EOF from
// the bounded HTTP response decoder. It is incomplete remote representation,
// not proof of a network cause; semantic JSON/protocol errors stay unmarked.
type CPUResponseReadError struct{ cause error }

func (e *CPUResponseReadError) Error() string { return "CPU remote response incomplete or read failed" }
func (e *CPUResponseReadError) Unwrap() error { return e.cause }

// CPUResponseCloseError remains an independent fatal ownership/cleanup result.
type CPUResponseCloseError struct{ cause error }

func (e *CPUResponseCloseError) Error() string { return "CPU response close failed" }
func (e *CPUResponseCloseError) Unwrap() error { return e.cause }

type cpuResponseReader struct{ io.Reader }

func (r cpuResponseReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	return n, cpuResponseReadError(err)
}

// CPUOutputMetadataError may be called only at a CPU remote-response decode
// boundary. Bare EOF denotes an incomplete representation; other errors and
// joins retain their original classification, including semantic failures.
func CPUOutputMetadataError(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return &CPUResponseReadError{cause: err}
	}
	return err
}
func cpuResponseReadError(err error) error {
	if err == nil || err == io.EOF {
		return err
	}
	return &CPUResponseReadError{cause: err}
}
func cpuResponseCloseError(err error) error {
	if err == nil {
		return nil
	}
	return &CPUResponseCloseError{cause: err}
}
func closeCPUResponse(body io.Closer, result *error) {
	if err := cpuResponseCloseError(body.Close()); err != nil {
		*result = errors.Join(*result, err)
	}
}
func NewCPUHTTP(cfg CPUHTTPConfig) (*CPUHTTP, error) {
	u, e := url.Parse(cfg.Endpoint)
	if e != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("explicit HTTPS API origin required")
	}
	if cfg.Client == nil || cfg.Authorize == nil || cfg.MaxSourceBytes < 1 || cfg.MaxSourceBytes > MaxPreparedSourceBytes || cfg.MaxOutputBytes < 1 || cfg.MaxOutputBytes >= int64(1<<63-1) || cfg.CapacityRefusalCooldown < 0 {
		return nil, errors.New("explicit client/auth/source/output bounds required")
	}
	if cfg.Owner == "" || cfg.Slug == "" || strings.ContainsAny(cfg.Owner+cfg.Slug, "/\\?#\r\n") || len(cfg.Owner) > 256 || len(cfg.Slug) > 256 {
		return nil, errors.New("invalid planned owner/slug")
	}
	if cfg.Source.Binding.MemoryDiagnosticsVersion != 0 && cfg.Source.Binding.MemoryDiagnosticsVersion != contracts.MemoryDiagnosticsVersion {
		return nil, errors.New("unsupported memory diagnostics version")
	}
	if cfg.Source.Binding.MemoryDiagnosticsVersion != 0 {
		stamped, err := ParseCPUPreparedSource(cfg.Source.Text)
		if err != nil || stamped.Binding != cfg.Source.Binding {
			return nil, errors.New("memory diagnostics require the original stamped source binding")
		}
	}
	if cfg.Source.Text != "" && !cpuCanonicalPrefix(cfg.Source.Binding.PublicationPrefix) {
		return nil, errors.New("missing bound compact output prefix")
	}
	if cfg.Source.Text != "" && (len(cfg.Source.Text) > cfg.MaxSourceBytes || !utf8.ValidString(cfg.Source.Text) || contracts.Hash([]byte(cfg.Source.Text)) != cfg.Source.SHA256) {
		return nil, errors.New("invalid immutable prepared source")
	}
	if cfg.InputStaging != nil {
		if cfg.QualifiedInput != nil {
			return nil, errors.New("supplied and automatic input configuration are mutually exclusive")
		}
		copy := cfg.InputStaging.clone()
		cfg.InputStaging = &copy
	}
	cfg.DownloadOrigins = append([]string(nil), cfg.DownloadOrigins...)
	if cfg.QualifiedInput != nil {
		copy := *cfg.QualifiedInput
		copy.Inventory = append([]contracts.Artifact(nil), copy.Inventory...)
		cfg.QualifiedInput = &copy
	}
	if cfg.KnownExecution != nil {
		ref := *cfg.KnownExecution
		if e = ref.Validate(); e != nil || ref.Owner != cfg.Owner || ref.Slug != cfg.Slug {
			return nil, errors.New("invalid exact recovered execution hint")
		}
		cfg.KnownExecution = &ref
	}
	client := *cfg.Client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client.Jar = nil
	p := &CPUHTTP{cfg: cfg, client: &client, origin: "https://" + u.Host, downloads: map[string]bool{"https://" + u.Host: true}}
	for _, origin := range cfg.DownloadOrigins {
		v, e := url.Parse(origin)
		if e != nil || v.Scheme != "https" || v.Host == "" || v.User != nil || v.RawQuery != "" || v.Fragment != "" || (v.Path != "" && v.Path != "/") {
			return nil, errors.New("invalid explicitly allowed download origin")
		}
		p.downloads["https://"+v.Host] = true
	}
	return p, nil
}
func (p *CPUHTTP) Kind() string { return CPUHTTPProtocol }
func (p *CPUHTTP) Stage(ctx context.Context, plan StagePlan) (StageResult, error) {
	if p.cfg.InputStaging != nil {
		return p.stageCPUInput(ctx, plan)
	}
	result := StageResult{Key: plan.Key, BundleDigest: plan.Bundle.BundleDigest}
	if e := ValidateCPUStagePlan(plan); e != nil {
		return result, e
	}
	if p.cfg.QualifiedInput == nil {
		return result, ErrAttachmentUnverified
	}
	if _, e := CPUInputBinding(plan, *p.cfg.QualifiedInput, p.cfg.Source.Binding.SubmissionKey); e != nil {
		return result, e
	}
	ref := p.cfg.QualifiedInput.Ref
	result.Input = &ref
	result.Ready = true
	return result, nil
}
func (p *CPUHTTP) source(intent SubmissionIntent) error {
	if e := ValidateCPUSubmission(intent); e != nil {
		return e
	}
	if p.cfg.QualifiedInput == nil {
		return ErrAttachmentUnverified
	}
	binding, e := CPUInputBinding(intent.Stage, *p.cfg.QualifiedInput, intent.Key)
	if e != nil {
		return e
	}
	binding.PublicationPrefix = p.cfg.Source.Binding.PublicationPrefix
	binding.MemoryDiagnosticsVersion = p.cfg.Source.Binding.MemoryDiagnosticsVersion
	if !cpuCanonicalPrefix(binding.PublicationPrefix) || intent.Input != binding.Input || p.cfg.Source.Binding != binding {
		return ErrAttachmentUnverified
	}
	stamp, e := BindCPUPreparedSource(binding, "")
	if e != nil {
		return e
	}
	if p.cfg.Source.Text == "" || !strings.HasPrefix(p.cfg.Source.Text, stamp.Text) || len(p.cfg.Source.Text) > p.cfg.MaxSourceBytes || contracts.Hash([]byte(p.cfg.Source.Text)) != p.cfg.Source.SHA256 {
		return errors.New("prepared source identity/stamp mismatch")
	}
	return nil
}
func cpuRetry(header http.Header) time.Duration {
	value := header.Get("Retry-After")
	if seconds, e := strconv.ParseInt(value, 10, 32); e == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	if date, e := http.ParseTime(value); e == nil && date.After(time.Now()) {
		return time.Until(date)
	}
	return 0
}
func (p *CPUHTTP) api(ctx context.Context, method string, input any) (*http.Response, error) {
	return p.apiService(ctx, "kernels.KernelsApiService", method, input)
}

// Service and method are private call-site constants, never operator choices.
func (p *CPUHTTP) apiService(ctx context.Context, service, method string, input any) (*http.Response, error) {
	body, e := json.Marshal(input)
	if e != nil {
		return nil, e
	}
	maximum := contracts.MaxMetadataBytes
	if service == "kernels.KernelsApiService" {
		maximum = 6*MaxPreparedSourceBytes + contracts.MaxMetadataBytes
	}
	if len(body) > maximum {
		return nil, errors.New("RPC request bound exceeded")
	}
	request, e := http.NewRequestWithContext(ctx, "POST", p.origin+"/v1/"+service+"/"+method, bytes.NewReader(body))
	if e != nil {
		return nil, e
	}
	request.Header.Set("Content-Type", "application/json")
	if e = p.cfg.Authorize(request); e != nil {
		return nil, &cpuTransportError{operation: "CPU API authorization failed", cause: e}
	}
	response, err := p.client.Do(request)
	if err != nil {
		return response, &cpuTransportError{operation: "CPU API request failed", cause: err}
	}
	return response, nil
}
func (p *CPUHTTP) rpc(ctx context.Context, method string, input, output any) (result error) {
	response, e := p.api(ctx, method, input)
	if e != nil {
		return e
	}
	defer closeCPUResponse(response.Body, &result)
	body := cpuResponseReader{Reader: response.Body}
	var status *CPUHTTPError
	if response.StatusCode != http.StatusOK {
		status = &CPUHTTPError{Status: response.StatusCode, RetryAfter: cpuRetry(response.Header)}
	}
	if method == "GetKernel" {
		target, ok := output.(*cpuKernelResponse)
		if !ok {
			return errors.New("invalid kernel response target")
		}
		e = decodeCPUKernel(body, target, p.cfg.MaxSourceBytes)
	} else {
		e = contracts.Decode(body, output)
	}
	e = CPUOutputMetadataError(e)
	if status != nil {
		status.bodyError = e
		return status
	}
	if e != nil {
		return &cpuTransportError{operation: "CPU API response decode failed", cause: e}
	}
	return nil
}
func cpuRemoteRetryAfter(err error) time.Duration {
	var remote *CPUHTTPError
	if errors.As(err, &remote) {
		return remote.RetryAfter
	}
	return 0
}
func cpuFailedSubmission(result SubmissionResult, err error) (SubmissionResult, error) {
	result.RetryAfter = cpuRemoteRetryAfter(err)
	return result, errors.Join(ErrSubmissionUnresolved, err)
}
func unknownSubmission(i SubmissionIntent) SubmissionResult {
	return SubmissionResult{Key: i.Key, BundleDigest: i.Stage.Bundle.BundleDigest, Disposition: Unknown}
}
func (p *CPUHTTP) Submit(ctx context.Context, intent SubmissionIntent) (SubmissionResult, error) {
	result := unknownSubmission(intent)
	if e := p.source(intent); e != nil {
		return result, e
	}
	request := cpuSaveRequest{Slug: p.cfg.Owner + "/" + p.cfg.Slug, NewTitle: p.cfg.Slug, Text: p.cfg.Source.Text, Language: "python", KernelType: "script", DatasetDataSources: []string{intent.Input.Owner + "/" + intent.Input.Slug}, KernelDataSources: []string{}, CompetitionDataSources: []string{}, ModelDataSources: []string{}, IsPrivate: true, EnableInternet: p.cfg.Internet, SessionTimeoutSeconds: intent.Stage.Bundle.Bundle.KaggleCPU.Profile.MaxSessionSeconds}
	var saved cpuSaveResponse
	saveError := p.rpc(ctx, "SaveKernel", request, &saved)
	responseRef := "/code/" + request.Slug
	identityMatches := saved.Ref == request.Slug || saved.Ref == responseRef && saved.URL == "https://www.kaggle.com"+responseRef
	if saved.VersionNumber != nil && *saved.VersionNumber > 0 && identityMatches && saved.KernelID > 0 {
		candidate := Ref{Owner: p.cfg.Owner, Slug: p.cfg.Slug, Version: *saved.VersionNumber, Private: true}
		result.CandidateExecution = &candidate
	}
	if saveError != nil {
		return cpuFailedSubmission(result, saveError)
	}
	if p.cfg.CapacityRefusalCooldown > 0 && cpuQualifiedCapacityRefusal(saved) {
		result.Disposition = NotDispatched
		result.NoDispatchReason = CPUCapacityRefusal
		result.RetryAfter = p.cfg.CapacityRefusalCooldown
		return result, ErrCPUCapacityRefused
	}
	if result.CandidateExecution == nil {
		return result, ErrSubmissionUnresolved
	}
	ref := *result.CandidateExecution
	if saved.Error != "" || len(saved.InvalidDatasetSources)+len(saved.InvalidKernelSources)+len(saved.InvalidCompetitionSources)+len(saved.InvalidModelSources) > 0 {
		return result, ErrSubmissionUnresolved
	}
	if e := p.correlate(ctx, intent, ref); e != nil {
		return cpuFailedSubmission(result, e)
	}
	result.Disposition = Found
	result.Execution = &ref
	return result, nil
}
func (p *CPUHTTP) ResolveSubmission(ctx context.Context, intent SubmissionIntent) (SubmissionResult, error) {
	result := unknownSubmission(intent)
	if e := p.source(intent); e != nil {
		return result, e
	}
	if p.cfg.KnownExecution == nil {
		return result, ErrSubmissionUnresolved
	}
	// Without a durably supplied exact candidate, GetKernel current/latest metadata
	// cannot establish a recovered version. A lookup miss NEVER means no creation.
	ref := *p.cfg.KnownExecution
	if e := p.correlate(ctx, intent, ref); e != nil {
		return cpuFailedSubmission(result, e)
	}
	result.Disposition = Found
	result.Execution = &ref
	return result, nil
}
func cpuVersion(ref Ref) cpuVersionRequest {
	return cpuVersionRequest{ref.Owner, ref.Slug, fmt.Sprintf("v%d", ref.Version)}
}
func (p *CPUHTTP) correlate(ctx context.Context, intent SubmissionIntent, ref Ref) error {
	return p.correlateVersion(ctx, ref, intent.Input)
}

func (p *CPUHTTP) correlateVersion(ctx context.Context, ref Ref, input Ref) error {
	var result cpuKernelResponse
	if e := p.rpc(ctx, "GetKernel", cpuVersion(ref), &result); e != nil {
		return e
	}
	m, b := result.Metadata, result.Blob
	// Pinned metadata flags are optional: missing false values remain Unknown,
	// not inferred CPU/privacy evidence. Numeric-string wire variants are also
	// unsupported here, not claimed impossible in actual service responses.
	if m == nil || b == nil || m.Ref != ref.Owner+"/"+ref.Slug || m.CurrentVersionNumber == nil || *m.CurrentVersionNumber != ref.Version || m.IsPrivate == nil || !*m.IsPrivate || m.EnableGPU == nil || *m.EnableGPU || m.EnableTPU == nil || *m.EnableTPU || m.EnableInternet == nil || *m.EnableInternet != p.cfg.Internet || (m.MachineShape != "" && m.MachineShape != "None") || len(m.DatasetDataSources) != 1 || m.DatasetDataSources[0] != input.Owner+"/"+input.Slug || len(m.KernelDataSources)+len(m.CompetitionDataSources)+len(m.ModelDataSources) > 0 || b.Source != p.cfg.Source.Text || b.Language != "python" || b.KernelType != "script" {
		return errors.New("exact source/private/input/version correlation unresolved")
	}
	return nil
}

type CPUStatus struct {
	RawStatus      json.RawMessage
	FailureMessage string
	Observation    Observation
}

func (p *CPUHTTP) Status(ctx context.Context, ref Ref) (CPUStatus, error) {
	var result CPUStatus
	if e := p.checkRef(ref); e != nil {
		return result, e
	}
	var raw *cpuStatusResponse
	e := p.rpc(ctx, "GetKernelSessionStatus", cpuVersion(ref), &raw)
	result.Observation = Observation{Execution: ref, SubmissionKey: p.cfg.Source.Binding.SubmissionKey, BundleDigest: p.cfg.Source.Binding.BundleDigest, Terminal: false, RetryAfter: cpuRemoteRetryAfter(e)}
	if raw != nil {
		result.RawStatus, result.FailureMessage = raw.Status, raw.FailureMessage
	} else if e == nil {
		e = errors.New("kernel status response must be an object")
	}
	// Omitted QUEUED remains unknown. Only a recognized logical terminal status
	// for our durably verified execution, freshly correlated with its original
	// private source/input/version, settles execution-slot accounting. This is
	// not physical VM death, member finality or a promise of next admission.
	if e == nil && cpuLogicalTerminal(result.RawStatus) && p.cfg.KnownExecution != nil && *p.cfg.KnownExecution == ref {
		e = p.correlateVersion(ctx, ref, p.cfg.Source.Binding.Input)
		result.Observation.Terminal = e == nil
		if e == nil {
			result.Observation.TerminalStatus = cpuTerminalStatus(result.RawStatus)
			if result.Observation.TerminalStatus == TerminalError {
				result.Observation.FailureReason = cpuNotebookFailureReason(result.FailureMessage)
			}
		}
	}
	result.Observation.RetryAfter = cpuRemoteRetryAfter(e)
	return result, e
}
func (p *CPUHTTP) Observe(ctx context.Context, ref Ref) (Observation, error) {
	status, e := p.Status(ctx, ref)
	return status.Observation, e
}
func (p *CPUHTTP) checkRef(ref Ref) error {
	if e := ref.Validate(); e != nil {
		return e
	}
	if ref.Owner != p.cfg.Owner || ref.Slug != p.cfg.Slug {
		return errors.New("foreign execution ref")
	}
	return nil
}
func (p *CPUHTTP) ListOutputs(ctx context.Context, ref Ref, cursor string) (OutputPage, error) {
	var page OutputPage
	if e := p.checkRef(ref); e != nil {
		return page, e
	}
	if len(cursor) > 4096 {
		return page, ErrCursorExpired
	}
	request := cpuFilesRequest{ref.Owner, ref.Slug, fmt.Sprintf("v%d", ref.Version), MaxOutputEntries, cursor}
	var result cpuOutputResponse
	err := p.rpc(ctx, "ListKernelSessionOutput", request, &result)
	var httpError *CPUHTTPError
	if errors.As(err, &httpError) {
		page.RetryAfter = httpError.RetryAfter
		if cursor != "" && (httpError.Status == 400 || httpError.Status == 410) {
			return page, errors.Join(ErrCursorExpired, err)
		}
	}
	if len(result.Files) > MaxOutputEntries || len(result.NextPageToken) > 4096 {
		return page, errors.New("output page bound exceeded")
	}
	page.Cursor = result.NextPageToken
	prefix := p.cfg.Source.Binding.PublicationPrefix
	if !cpuCanonicalPrefix(prefix) {
		return page, errors.New("missing bound compact prefix")
	}
	seen := map[string]bool{}
	for _, file := range result.Files {
		if !contracts.ValidPath(file.FileName) || path.Clean(file.FileName) != file.FileName {
			page.Cursor = cursor
			return page, errors.Join(err, errors.New("unconfined saved output name"))
		}
		if !strings.HasPrefix(file.FileName, prefix+"/") {
			continue
		}
		logical := strings.TrimPrefix(file.FileName, prefix+"/")
		// Session-output inventory supplies paths, not payload lengths. Its
		// signed URLs and log are deliberately unused; OpenOutput obtains its
		// own fresh exact-version redirect and enforces the existing byte cap.
		if cpuHousekeeping(logical, nil) {
			continue
		}
		if seen[logical] || !p.logicalOutput(logical) {
			page.Cursor = cursor
			return page, errors.Join(err, errors.New("unknown compact output path"))
		}
		seen[logical] = true
		page.Entries = append(page.Entries, OutputEntry{Path: logical})
	}
	if e := page.Validate(); e != nil {
		return OutputPage{}, e
	}
	// Exhausted transient pagination is not a durable complete output inventory.
	page.Complete = false
	return page, err
}
func (p *CPUHTTP) OpenOutput(ctx context.Context, ref Ref, path string) (io.ReadCloser, error) {
	if e := p.checkRef(ref); e != nil {
		return nil, e
	}
	if !p.logicalOutput(path) || !cpuCanonicalPrefix(p.cfg.Source.Binding.PublicationPrefix) {
		return nil, errors.New("invalid logical compact output path")
	}
	request := struct {
		OwnerSlug     string `json:"ownerSlug"`
		KernelSlug    string `json:"kernelSlug"`
		FilePath      string `json:"filePath"`
		VersionNumber int64  `json:"versionNumber"`
	}{ref.Owner, ref.Slug, p.cfg.Source.Binding.PublicationPrefix + "/" + path, ref.Version}
	maximum := p.cfg.MaxOutputBytes
	diagnostic := p.MemoryDiagnosticsVersion() == contracts.MemoryDiagnosticsVersion && path == contracts.MemoryDiagnosticsPath
	if diagnostic {
		maximum = min(maximum, int64(contracts.MaxMemoryDiagnosticsBytes))
	}
	return p.openOutputDownload(ctx, request, maximum, false, diagnostic)
}

// MemoryDiagnosticsVersion is authority from the original stamped source, not
// mutable deployment configuration, agent version text or a listing hint.
func (p *CPUHTTP) MemoryDiagnosticsVersion() int {
	return p.cfg.Source.Binding.MemoryDiagnosticsVersion
}

func (p *CPUHTTP) logicalOutput(name string) bool {
	return cpuLogicalOutput(name) || p.MemoryDiagnosticsVersion() == contracts.MemoryDiagnosticsVersion && name == contracts.MemoryDiagnosticsPath
}

// Both output forms use the same fixed RPC and one-hop, credential-free GET.
// identityEncoding is required only for archive entity-byte accounting; ordinary
// per-file output keeps its existing HTTP content-encoding behavior.
func (p *CPUHTTP) openOutputDownload(ctx context.Context, request any, maximum int64, identityEncoding, diagnostic bool) (io.ReadCloser, error) {
	response, e := p.api(ctx, "DownloadKernelOutput", request)
	if e != nil {
		return nil, e
	}
	closeErr := cpuResponseCloseError(response.Body.Close())
	if response.StatusCode != http.StatusFound && response.StatusCode != http.StatusMovedPermanently {
		return nil, errors.Join(&CPUHTTPError{Status: response.StatusCode, RetryAfter: cpuRetry(response.Header)}, closeErr)
	}
	if closeErr != nil {
		return nil, closeErr
	}
	location, e := url.Parse(response.Header.Get("Location"))
	if e != nil || location.Scheme != "https" || location.Host == "" || location.User != nil || location.Fragment != "" || !p.downloads[location.Scheme+"://"+location.Host] {
		return nil, errors.New("unsigned/unapproved download origin")
	}
	// Fresh exact-version RPC obtains each signed URL. No auth/cookies forwarded.
	download, e := http.NewRequestWithContext(ctx, "GET", location.String(), nil)
	if e != nil {
		return nil, &cpuTransportError{operation: "CPU output download request failed", cause: e}
	}
	if identityEncoding {
		download.Header.Set("Accept-Encoding", "identity")
	}
	stream, e := p.client.Do(download)
	if e != nil {
		return nil, &cpuTransportError{operation: "CPU output download failed", cause: e}
	}
	if stream.StatusCode != http.StatusOK {
		return nil, errors.Join(&CPUHTTPError{Status: stream.StatusCode, RetryAfter: cpuRetry(stream.Header)}, cpuResponseCloseError(stream.Body.Close()))
	}
	if identityEncoding {
		encoding := strings.TrimSpace(stream.Header.Get("Content-Encoding"))
		if stream.Uncompressed || len(stream.Header.Values("Content-Encoding")) > 1 || encoding != "" && !strings.EqualFold(encoding, "identity") {
			return nil, errors.Join(errors.New("output archive requires identity HTTP content encoding"), cpuResponseCloseError(stream.Body.Close()))
		}
	}
	if stream.ContentLength > maximum {
		var bound error = errors.New("output stream bound exceeded")
		if diagnostic {
			bound = &CPUDiagnosticSizeError{}
		}
		return nil, errors.Join(bound, cpuResponseCloseError(stream.Body.Close()))
	}
	closer := &cpuOutputReader{body: stream.Body, remaining: maximum, diagnostic: diagnostic, cancelDone: make(chan struct{})}
	closer.stop = context.AfterFunc(ctx, func() { defer close(closer.cancelDone); closer.closeBody() })
	return closer, nil
}

type cpuOutputReader struct {
	body           io.ReadCloser
	remaining      int64
	diagnostic     bool
	stop           func() bool
	cancelDone     chan struct{}
	closeOnce      sync.Once
	closeError     error
	bodyCloseOnce  sync.Once
	bodyCloseError error
}

func (r *cpuOutputReader) Read(dst []byte) (int, error) {
	if int64(len(dst)) > r.remaining+1 {
		dst = dst[:r.remaining+1]
	}
	n, e := r.body.Read(dst)
	r.remaining -= int64(n)
	if r.remaining < 0 {
		if r.diagnostic {
			// Exact EOF accompanying the last bytes is ordinary termination.
			// Every other actual Read failure remains an independent remote
			// response cause, never disguised as an optional size-only no-op.
			if e == io.EOF {
				e = nil
			}
			return n, errors.Join(&CPUDiagnosticSizeError{}, cpuResponseReadError(e))
		}
		return n, errors.New("output stream bound exceeded")
	}
	return n, cpuResponseReadError(e)
}
func (r *cpuOutputReader) closeBody() {
	r.bodyCloseOnce.Do(func() { r.bodyCloseError = cpuResponseCloseError(r.body.Close()) })
}
func (r *cpuOutputReader) Close() error {
	r.closeOnce.Do(func() {
		if !r.stop() {
			<-r.cancelDone
		}
		r.closeBody()
		r.closeError = r.bodyCloseError
	})
	return r.closeError
}
