package kaggle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
)

const cpuInputSyntheticHandle = `{"token":"SYNTHETIC_UPLOAD_TOKEN","createUrl":"https://upload.synthetic.invalid/owned/SYNTHETIC_CAPABILITY"}`

type cpuInputCountingJar struct{ reads, writes atomic.Int64 }

func (j *cpuInputCountingJar) Cookies(*url.URL) []*http.Cookie {
	j.reads.Add(1)
	return []*http.Cookie{{Name: "synthetic", Value: "SYNTHETIC_COOKIE"}}
}
func (j *cpuInputCountingJar) SetCookies(*url.URL, []*http.Cookie) { j.writes.Add(1) }

type cpuInputRoundTripFunc func(*http.Request) (*http.Response, error)

func (f cpuInputRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func cpuInputHTTPProvider(t *testing.T, server *httptest.Server) *CPUHTTP {
	t.Helper()
	provider, err := NewCPUHTTP(cpuConfig(server, nil, PreparedSource{}))
	if err != nil {
		t.Fatal(err)
	}
	return provider
}
func cpuInputHTTPCall(ctx context.Context, p *CPUHTTP, operation string, manifest CPUInputManifest, checkpoint CPUInputCheckpoint) error {
	if operation == "blob" {
		_, err := p.startCPUInputBlobOnce(ctx, "hermes-agent", manifest.Files[0].Artifact)
		return err
	}
	_, err := p.createCPUInputDatasetOnce(ctx, manifest, checkpoint)
	return err
}

func TestCPUInputHTTPPinnedRoutesPrivateFieldsAndNoStatePromotion(t *testing.T) {
	manifest, checkpoint := cpuDatasetWireFixture(t)
	beforeManifest, beforeCheckpoint := encodedInputHTTP(t, manifest), encodedInputHTTP(t, checkpoint)
	var blobs, creates, kernels, capabilityCalls atomic.Int64
	capability := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { capabilityCalls.Add(1) }))
	defer capability.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer fake-memory-only" || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Cookie") != "" {
			t.Error("input RPC method/auth/content/cookie contract changed")
			w.WriteHeader(400)
			return
		}
		switch r.URL.Path {
		case "/v1/blobs.BlobApiService/StartBlobUpload":
			blobs.Add(1)
			var request cpuBlobUploadRequest
			if err := contracts.Decode(r.Body, &request); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			artifact := manifest.Files[0].Artifact
			if request.Type != "DATASET" || request.Name != "hermes-agent" || request.ContentType != artifact.MediaType || request.ContentLength != artifact.Size {
				t.Error("blob request does not bind declared filename/type/bytes")
			}
			cpuJSON(t, w, map[string]string{"token": "SYNTHETIC_UPLOAD_TOKEN", "createUrl": capability.URL + "/owned/SYNTHETIC_CAPABILITY"})
		case "/v1/datasets.DatasetApiService/CreateDataset":
			creates.Add(1)
			var request cpuDatasetCreateRequest
			if err := contracts.Decode(r.Body, &request); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			if request.OwnerSlug != checkpoint.Dataset.Owner || request.Slug != checkpoint.Dataset.Slug || request.Title != checkpoint.Dataset.Title || request.LicenseName != checkpoint.Dataset.LicenseName || !request.IsPrivate {
				t.Error("private dataset intent changed")
			}
			if len(request.Files) != 1 || request.Files[0].Token != checkpoint.Uploads[0].Token || len(request.Directories) != 1 || request.Directories[0].Name != "blobs" || len(request.Directories[0].Files) != len(checkpoint.Uploads)-1 {
				t.Error("fixed agent/blob directory layout changed")
				w.WriteHeader(400)
				return
			}
			for i, file := range request.Directories[0].Files {
				if file.Token != checkpoint.Uploads[i+1].Token {
					t.Error("blob tokens reordered")
				}
			}
			// Deliberately an unrecognized status: it is opaque wire evidence,
			// neither an invented accepted-status vocabulary nor exact v1 proof.
			io.WriteString(w, `{"ref":"synthetic-owner/input","url":"https://synthetic.invalid/private/path","status":"opaque-wire-state","error":"","invalidTags":[]}`)
		case "/v1/kernels.KernelsApiService/GetKernelSessionStatus":
			kernels.Add(1)
			io.WriteString(w, `{}`)
		default:
			t.Error("unexpected service/method route")
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	p := cpuInputHTTPProvider(t, server)
	handle, err := p.startCPUInputBlobOnce(context.Background(), "hermes-agent", manifest.Files[0].Artifact)
	if err != nil || handle.Token == "" || handle.CreateURL == "" {
		t.Fatal("valid blob handle not returned", err)
	}
	response, err := p.createCPUInputDatasetOnce(context.Background(), manifest, checkpoint)
	if err != nil || response.Ref == nil || response.URL == nil || response.Status == nil || *response.Status != "opaque-wire-state" || response.Error == nil || *response.Error != "" || response.InvalidTags == nil {
		t.Fatal("optional response field presence lost", err)
	}
	if err = p.rpc(context.Background(), "GetKernelSessionStatus", struct{}{}, &struct{}{}); err != nil {
		t.Fatal("kernel routing regression", err)
	}
	if blobs.Load() != 1 || creates.Load() != 1 || kernels.Load() != 1 || capabilityCalls.Load() != 0 {
		t.Fatal("one-attempt counts changed or returned upload capability was followed", blobs.Load(), creates.Load(), kernels.Load(), capabilityCalls.Load())
	}
	if !bytes.Equal(beforeManifest, encodedInputHTTP(t, manifest)) || !bytes.Equal(beforeCheckpoint, encodedInputHTTP(t, checkpoint)) || checkpoint.CreateAcknowledged || p.cfg.QualifiedInput != nil || p.cfg.Source.Text != "" || p.cfg.KnownExecution != nil {
		t.Fatal("wire operation mutated caller authority or promoted input readiness")
	}
	intent, _, _ := cpuFixture(t)
	stage, err := p.Stage(context.Background(), intent.Stage)
	if !errors.Is(err, ErrAttachmentUnverified) || stage.Ready || stage.Input != nil {
		t.Fatal("create response became staged private/version/READY evidence")
	}
}

func encodedInputHTTP(t *testing.T, value any) []byte {
	t.Helper()
	body, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func TestCPUInputHTTPRejectsInvalidIntentBeforeDispatch(t *testing.T) {
	manifest, original := cpuDatasetWireFixture(t)
	var calls atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); io.WriteString(w, `{}`) }))
	defer server.Close()
	p := cpuInputHTTPProvider(t, server)
	for _, change := range []func(*CPUInputCheckpoint){
		func(c *CPUInputCheckpoint) { c.DatasetCreateStarted = false },
		func(c *CPUInputCheckpoint) { c.CreateAcknowledged = true },
		func(c *CPUInputCheckpoint) { c.Uploads[0].Complete = false },
		func(c *CPUInputCheckpoint) { c.Uploads[0].Token = "" },
	} {
		checkpoint := original.Clone()
		change(&checkpoint)
		before := encodedInputHTTP(t, checkpoint)
		if _, err := p.createCPUInputDatasetOnce(context.Background(), manifest, checkpoint); err == nil {
			t.Fatal("unrecorded/incomplete/acknowledged create dispatched")
		}
		if !bytes.Equal(before, encodedInputHTTP(t, checkpoint)) {
			t.Fatal("rejected request mutated checkpoint")
		}
	}
	for _, name := range []string{"", "blobs/nested", "../outside"} {
		if _, err := p.startCPUInputBlobOnce(context.Background(), name, manifest.Files[0].Artifact); err == nil {
			t.Fatal("invalid upload name dispatched")
		}
	}
	bad := manifest.Files[0].Artifact
	bad.Size = -1
	if _, err := p.startCPUInputBlobOnce(context.Background(), "hermes-agent", bad); err == nil {
		t.Fatal("invalid artifact dispatched")
	}
	if calls.Load() != 0 {
		t.Fatal("invalid local request reached HTTP", calls.Load())
	}
}

func TestCPUInputHTTPNonSuccessRetainsRemoteStatusCauseAndNoAck(t *testing.T) {
	manifest, checkpoint := cpuDatasetWireFixture(t)
	for _, operation := range []string{"blob", "create"} {
		for _, status := range []int{429, 500} {
			t.Run(operation+"/"+http.StatusText(status), func(t *testing.T) {
				var calls atomic.Int64
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					calls.Add(1)
					w.Header().Set("Retry-After", "7")
					w.WriteHeader(status)
					io.WriteString(w, "not JSON SYNTHETIC_CAPABILITY")
				}))
				defer server.Close()
				p := cpuInputHTTPProvider(t, server)
				err := cpuInputHTTPCall(context.Background(), p, operation, manifest, checkpoint)
				var remote *CPUHTTPError
				var syntax *json.SyntaxError
				if err == nil || !errors.As(err, &remote) || remote.Status != status || remote.RetryAfter != 7*time.Second || !errors.As(err, &syntax) || remote.Unwrap() == nil || calls.Load() != 1 {
					t.Fatal("HTTP/decode/RetryAfter provenance or single attempt lost", err)
				}
				if strings.Contains(err.Error(), "SYNTHETIC") {
					t.Fatal("raw remote body exposed")
				}
				independent := errors.New("independent local metadata failure")
				if !errors.Is(errors.Join(err, independent), independent) {
					t.Fatal("remote classification swallowed outer local sibling")
				}
			})
		}
	}
	// Even a fully valid upload handle in a non-200 response is not a handle
	// acknowledgment. Likewise a valid empty create object cannot override 500.
	for _, operation := range []string{"blob", "create"} {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(500)
			if operation == "blob" {
				io.WriteString(w, cpuInputSyntheticHandle)
			} else {
				io.WriteString(w, `{}`)
			}
		}))
		p := cpuInputHTTPProvider(t, server)
		if operation == "blob" {
			response, err := p.startCPUInputBlobOnce(context.Background(), "hermes-agent", manifest.Files[0].Artifact)
			if err == nil || response != (cpuBlobUploadResponse{}) {
				t.Fatal("HTTP failure exposed an acknowledged upload handle")
			}
		} else {
			response, err := p.createCPUInputDatasetOnce(context.Background(), manifest, checkpoint)
			if err == nil || !reflect.DeepEqual(response, cpuDatasetCreateResponse{}) {
				t.Fatal("HTTP failure exposed a create acknowledgment")
			}
		}
		server.Close()
	}
}

func TestCPUInputHTTPStrictBoundedResponsesAndStaticErrors(t *testing.T) {
	manifest, checkpoint := cpuDatasetWireFixture(t)
	for _, operation := range []string{"blob", "create"} {
		bodies := []string{`null`, `{`, `{} {}`, `{"SYNTHETIC_CAPABILITY":true}`, strings.Repeat(" ", contracts.MaxMetadataBytes+1)}
		if operation == "blob" {
			bodies = append(bodies, `{}`, `{"token":"SYNTHETIC_TOKEN"}`, `{"token":null,"createUrl":null}`, `{"token":"one","token":"two"}`)
		} else {
			bodies = append(bodies, `{"ref":null}`, `{"url":null}`, `{"status":null}`, `{"error":null}`, `{"invalidTags":null}`, `{"invalidTags":[null]}`, `{"ref":"one","Ref":"two"}`, `{"version":1}`, `{"isPrivate":true}`)
		}
		for i, body := range bodies {
			t.Run(operation+"/invalid-"+string(rune('a'+i)), func(t *testing.T) {
				var calls atomic.Int64
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); io.WriteString(w, body) }))
				defer server.Close()
				err := cpuInputHTTPCall(context.Background(), cpuInputHTTPProvider(t, server), operation, manifest, checkpoint)
				if err == nil || calls.Load() != 1 || strings.Contains(err.Error(), "SYNTHETIC_CAPABILITY") {
					t.Fatal("invalid response accepted/retried/exposed", err)
				}
			})
		}
		base := `{}`
		if operation == "blob" {
			base = cpuInputSyntheticHandle
		}
		body := base + strings.Repeat(" ", contracts.MaxMetadataBytes-len(base))
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, body) }))
		if err := cpuInputHTTPCall(context.Background(), cpuInputHTTPProvider(t, server), operation, manifest, checkpoint); err != nil {
			t.Fatal("exact metadata response limit rejected", err)
		}
		server.Close()
	}
	for _, body := range []string{`{}`, `{"ref":"","url":"","status":"READY","error":"","invalidTags":[]}`} {
		response, err := decodeCPUInputDatasetCreateResponse(strings.NewReader(body))
		if err != nil {
			t.Fatal("valid wire-only object rejected", err)
		}
		if body == `{}` && (response.Ref != nil || response.Status != nil) {
			t.Fatal("missing fields were invented")
		}
	}
	for _, cause := range []error{context.Canceled, io.ErrUnexpectedEOF, errors.Join(context.Canceled, io.ErrUnexpectedEOF)} {
		_, err := decodeCPUInputDatasetCreateResponse(cpuInputErrorReader{err: cause})
		if err == nil || !errors.Is(err, cause) || err.Error() != "CPU input API operation failed" {
			t.Fatal("masked create decode lost its structured cause", err)
		}
	}
}

func TestCPUInputHTTPCreateSemanticRejectionDoesNotInterpretStatus(t *testing.T) {
	manifest, checkpoint := cpuDatasetWireFixture(t)
	for _, body := range []string{`{"error":"SYNTHETIC_CAPABILITY"}`, `{"invalidTags":["SYNTHETIC_CAPABILITY"]}`} {
		var calls atomic.Int64
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); io.WriteString(w, body) }))
		_, err := cpuInputHTTPProvider(t, server).createCPUInputDatasetOnce(context.Background(), manifest, checkpoint)
		if !errors.Is(err, errCPUInputDatasetRejected) || strings.Contains(err.Error(), "SYNTHETIC") || calls.Load() != 1 {
			t.Fatal("semantic rejection lost or leaked", err)
		}
		server.Close()
	}
}

func TestCPUInputHTTPRedirectsNeverFollowAndJarIsUnused(t *testing.T) {
	manifest, checkpoint := cpuDatasetWireFixture(t)
	for _, operation := range []string{"blob", "create"} {
		var foreignCalls, apiCalls atomic.Int64
		foreign := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { foreignCalls.Add(1) }))
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			apiCalls.Add(1)
			if r.Header.Get("Authorization") != "Bearer fake-memory-only" || r.Header.Get("Cookie") != "" {
				t.Error("API auth/cookie confinement changed")
			}
			w.Header().Set("Set-Cookie", "session=SYNTHETIC_COOKIE; Secure")
			w.Header().Set("Location", foreign.URL+"/SYNTHETIC_CAPABILITY")
			w.WriteHeader(http.StatusTemporaryRedirect)
			io.WriteString(w, `{}`)
		}))
		cfg := cpuConfig(server, nil, PreparedSource{})
		jar := &cpuInputCountingJar{}
		cfg.Client.Jar = jar
		p, err := NewCPUHTTP(cfg)
		if err != nil {
			t.Fatal(err)
		}
		err = cpuInputHTTPCall(context.Background(), p, operation, manifest, checkpoint)
		var remote *CPUHTTPError
		if !errors.As(err, &remote) || remote.Status != 307 || apiCalls.Load() != 1 || foreignCalls.Load() != 0 || jar.reads.Load() != 0 || jar.writes.Load() != 0 {
			t.Fatal("redirect/cookie jar escaped single private RPC", err)
		}
		server.Close()
		foreign.Close()
	}
}

func TestCPUInputHTTPTimeoutAndJoinedTransportFailureAreOneAttempt(t *testing.T) {
	manifest, checkpoint := cpuDatasetWireFixture(t)
	for _, operation := range []string{"blob", "create"} {
		var calls atomic.Int64
		entered, release := make(chan struct{}), make(chan struct{})
		server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1); close(entered); <-release }))
		p := cpuInputHTTPProvider(t, server)
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		done := make(chan error, 1)
		go func() { done <- cpuInputHTTPCall(ctx, p, operation, manifest, checkpoint) }()
		var err error
		select {
		case <-entered:
		case <-ctx.Done():
		}
		select {
		case err = <-done:
		case <-time.After(2 * time.Second):
			cancel()
			close(release)
			<-done
			server.Close()
			t.Fatal("timed-out input RPC did not return")
		}
		cancel()
		close(release)
		server.Close()
		if !errors.Is(err, context.DeadlineExceeded) || calls.Load() != 1 {
			t.Fatal("timeout retried or lost cancellation cause", err, calls.Load())
		}
	}
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unexpected real transport") }))
	defer server.Close()
	cfg := cpuConfig(server, nil, PreparedSource{})
	independent := errors.New("local independent transport failure")
	joined := errors.Join(context.Canceled, independent)
	var calls atomic.Int64
	cfg.Client.Transport = cpuInputRoundTripFunc(func(*http.Request) (*http.Response, error) { calls.Add(1); return nil, joined })
	p, err := NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, operation := range []string{"blob", "create"} {
		err := cpuInputHTTPCall(context.Background(), p, operation, manifest, checkpoint)
		var remote *CPUHTTPError
		if err == nil || errors.As(err, &remote) || !errors.Is(err, context.Canceled) || !errors.Is(err, independent) || err.Error() != "CPU input API operation failed" {
			t.Fatal("joined local failure was treated as remote/cancellation-only", err)
		}
	}
	if calls.Load() != 2 {
		t.Fatal("joined transport failure retried", calls.Load())
	}
}

func TestCPUInputHTTPRequestLimitDoesNotRelaxKernelBound(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		io.WriteString(w, `{}`)
	}))
	defer server.Close()
	p := cpuInputHTTPProvider(t, server)
	payload := struct {
		Value string `json:"value"`
	}{strings.Repeat("x", contracts.MaxMetadataBytes)}
	if _, err := p.apiService(context.Background(), "blobs.BlobApiService", "StartBlobUpload", payload); err == nil || calls.Load() != 0 {
		t.Fatal("input request metadata bound was relaxed")
	}
	response, err := p.api(context.Background(), "GetKernelSessionStatus", payload)
	if err != nil {
		t.Fatal("existing kernel request allowance changed", err)
	}
	response.Body.Close()
	if calls.Load() != 1 {
		t.Fatal("kernel delegation did not issue exactly one RPC")
	}
}
