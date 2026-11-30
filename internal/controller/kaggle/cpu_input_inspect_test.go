package kaggle

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
)

type cpuInspectionOperation struct {
	method string
	call   func(context.Context, *CPUHTTP) (any, error)
	zero   any
	valid  string
	dup    string
}

func cpuInspectionOperations() []cpuInspectionOperation {
	return []cpuInspectionOperation{
		{"GetDataset", func(ctx context.Context, p *CPUHTTP) (any, error) {
			return p.getCPUInputDataset(ctx, "inputs", "private-data")
		}, cpuInputDatasetMetadata{}, `{"ref":"inputs/private-data","isPrivate":true,"currentVersionNumber":7}`, `{"ref":"one","REF":"two"}`},
		{"GetDatasetStatus", func(ctx context.Context, p *CPUHTTP) (any, error) {
			return p.getCPUInputDatasetStatus(ctx, "inputs", "private-data")
		}, cpuInputDatasetStatus{}, `{"status":"READY"}`, `{"status":0,"status":1}`},
		{"ListDatasetFiles", func(ctx context.Context, p *CPUHTTP) (any, error) {
			return p.listCPUInputDatasetFiles(ctx, "inputs", "private-data", 7, "opaque-token", 2)
		}, cpuInputDatasetFiles{}, `{"datasetFiles":[{"name":"blobs/file","totalBytes":4}],"nextPageToken":"next"}`, `{"datasetFiles":[],"datasetFiles":[]}`},
	}
}

func TestCPUInputInspectionRequestsPresenceAndOnePage(t *testing.T) {
	_, input, source := cpuFixture(t)
	var calls, mode atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		calls.Add(1)
		if request.Method != "POST" || request.Header.Get("Authorization") != "Bearer fake-memory-only" {
			t.Error("wrong inspection method or explicit authorization")
		}
		var fields map[string]json.RawMessage
		if err := contracts.Decode(request.Body, &fields); err != nil {
			t.Error(err)
		}
		if string(fields["ownerSlug"]) != `"inputs"` || string(fields["datasetSlug"]) != `"private-data"` {
			t.Error("dataset identity inferred from notebook identity", fields)
		}
		w.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case "/v1/datasets.DatasetApiService/GetDataset":
			if len(fields) != 2 {
				t.Error("unexpected GetDataset request fields")
			}
			body := `{}`
			if mode.Load() == 1 {
				body = `{"id":0,"ref":"","isPrivate":false,"currentVersionNumber":0,"files":[{"name":"blobs/file","totalBytes":0}]}`
			}
			if mode.Load() == 2 {
				body = `{"id":9,"ref":"inputs/private-data","isPrivate":true,"currentVersionNumber":7,"ownerRef":"inputs","files":[{"name":"blobs/file","totalBytes":4}],"versions":[{"versionNumber":7,"status":"READY","creationDate":"2026-01-01T00:00:00Z"}],"tags":[],"description":"opaque SDK metadata"}`
			}
			_, _ = io.WriteString(w, body)
		case "/v1/datasets.DatasetApiService/GetDatasetStatus":
			if len(fields) != 2 {
				t.Error("status unexpectedly requested/discovered a version")
			}
			bodies := []string{`{}`, `{"status":0}`, `{"status":"NOT_YET_PERSISTED"}`, `{"status":"READY"}`, `{"status":"future-opaque-state"}`, `{"status":null}`}
			_, _ = io.WriteString(w, bodies[mode.Load()])
		case "/v1/datasets.DatasetApiService/ListDatasetFiles":
			if len(fields) != 5 || string(fields["datasetVersionNumber"]) != "7" || string(fields["pageSize"]) != "2" || string(fields["pageToken"]) != `"opaque-token"` {
				t.Error("not an explicit exact-version single-page request", fields)
			}
			_, _ = io.WriteString(w, `{"datasetFiles":[{"ref":"file-ref","name":"blobs/file","totalBytes":4}],"nextPageToken":"next"}`)
		default:
			t.Error("unexpected service/kernel request", request.URL.Path)
			http.Error(w, "unexpected", 500)
		}
	}))
	defer server.Close()
	p, err := NewCPUHTTP(cpuConfig(server, &input, source))
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []int64{0, 1, 2} {
		mode.Store(value)
		before := calls.Load()
		metadata, err := p.getCPUInputDataset(context.Background(), "inputs", "private-data")
		if err != nil || calls.Load() != before+1 {
			t.Fatal("metadata request count", err)
		}
		if value == 0 && (metadata.ID != nil || metadata.Ref != nil || metadata.IsPrivate != nil || metadata.CurrentVersionNumber != nil) {
			t.Fatal("omission became an identity/privacy/version observation")
		}
		if value == 1 && (metadata.ID == nil || *metadata.ID != 0 || metadata.Ref == nil || *metadata.Ref != "" || metadata.IsPrivate == nil || *metadata.IsPrivate || metadata.CurrentVersionNumber == nil || *metadata.CurrentVersionNumber != 0 || metadata.Files[0].TotalBytes == nil || *metadata.Files[0].TotalBytes != 0) {
			t.Fatal("explicit false/zero presence lost")
		}
		if value == 2 && (metadata.IsPrivate == nil || !*metadata.IsPrivate || metadata.CurrentVersionNumber == nil || *metadata.CurrentVersionNumber != 7 || metadata.OwnerRef == nil || *metadata.OwnerRef != "inputs" || len(metadata.Versions) != 1) {
			t.Fatal("positive wire fields lost")
		}
	}
	for i, raw := range []string{"", "0", `"NOT_YET_PERSISTED"`, `"READY"`, `"future-opaque-state"`, "null"} {
		mode.Store(int64(i))
		before := calls.Load()
		status, err := p.getCPUInputDatasetStatus(context.Background(), "inputs", "private-data")
		if err != nil || string(status.RawStatus) != raw || calls.Load() != before+1 {
			t.Fatal("status was interpreted/normalized or another RPC issued", err)
		}
		if i == 0 && status.RawStatus != nil {
			t.Fatal("omission synthesized a status")
		}
	}
	before := calls.Load()
	files, err := p.listCPUInputDatasetFiles(context.Background(), "inputs", "private-data", 7, "opaque-token", 2)
	if err != nil || calls.Load() != before+1 || len(files.DatasetFiles) != 1 || files.NextPageToken == nil || *files.NextPageToken != "next" {
		t.Fatal("single page/cursor was changed or followed", err)
	}
}

func TestCPUInputInspectionStrictBoundedEnvelopes(t *testing.T) {
	for _, operation := range cpuInspectionOperations() {
		t.Run(operation.method, func(t *testing.T) {
			for _, body := range []string{`null`, `[]`, `true`, `0`, ``, `{`, `{"SYNTHETIC-CAPABILITY":1}`, `{"metadata":{}}`, `{"isPrivate":"true"}`, `{"currentVersionNumber":"7"}`, operation.dup, `{} {}`, strings.Repeat(" ", contracts.MaxMetadataBytes+1)} {
				_, input, source := cpuFixture(t)
				var calls atomic.Int64
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); _, _ = io.WriteString(w, body) }))
				p, err := NewCPUHTTP(cpuConfig(server, &input, source))
				if err != nil {
					server.Close()
					t.Fatal(err)
				}
				result, err := operation.call(context.Background(), p)
				server.Close()
				if err == nil || calls.Load() != 1 || !reflect.DeepEqual(result, operation.zero) {
					t.Fatal("invalid response supplied wire evidence", operation.method)
				}
				if strings.Contains(err.Error(), "SYNTHETIC-CAPABILITY") {
					t.Fatal("decode error exposed response field")
				}
			}
		})
	}
}

type cpuInspectionBody struct {
	io.Reader
	closed   *atomic.Int64
	closeErr error
}

func (b cpuInspectionBody) Close() error { b.closed.Add(1); return b.closeErr }

func TestCPUInputInspectionErrorsCloseAndNoPositiveEvidence(t *testing.T) {
	for _, operation := range cpuInspectionOperations() {
		for _, mode := range []string{"429-malformed-close", "500-valid", "redirect", "read-cancel-close", "success-close", "timeout"} {
			t.Run(operation.method+"/"+mode, func(t *testing.T) {
				_, input, source := cpuFixture(t)
				var calls, closes atomic.Int64
				closeFailure := errors.New("SYNTHETIC-CAPABILITY close failure")
				readFailure := errors.New("SYNTHETIC-CAPABILITY read failure")
				client := &http.Client{Transport: cpuInputRoundTripFunc(func(request *http.Request) (*http.Response, error) {
					calls.Add(1)
					if request.URL.Path != "/v1/datasets.DatasetApiService/"+operation.method {
						t.Error("wrong service path")
					}
					if mode == "timeout" {
						return nil, context.DeadlineExceeded
					}
					status, body := http.StatusOK, operation.valid
					var reader io.Reader
					var closeErr error
					header := http.Header{}
					switch mode {
					case "429-malformed-close":
						status, body, closeErr = 429, "not JSON", closeFailure
						header.Set("Retry-After", "2")
					case "500-valid":
						status = 500
					case "redirect":
						status, body = 302, `{}`
						header.Set("Location", "https://synthetic.invalid/SYNTHETIC-CAPABILITY")
					case "read-cancel-close":
						reader, closeErr = cpuInputErrorReader{err: errors.Join(context.Canceled, readFailure)}, closeFailure
					case "success-close":
						closeErr = closeFailure
					}
					if reader == nil {
						reader = strings.NewReader(body)
					}
					return &http.Response{StatusCode: status, Header: header, Body: cpuInspectionBody{Reader: reader, closed: &closes, closeErr: closeErr}}, nil
				})}
				cfg := CPUHTTPConfig{Endpoint: "https://synthetic.invalid", Client: client, Authorize: func(*http.Request) error { return nil }, QualifiedInput: &input, Source: source, MaxSourceBytes: MaxPreparedSourceBytes, MaxOutputBytes: 1 << 20, Owner: "owner", Slug: "planned-private"}
				p, err := NewCPUHTTP(cfg)
				if err != nil {
					t.Fatal(err)
				}
				result, err := operation.call(context.Background(), p)
				if err == nil || calls.Load() != 1 || !reflect.DeepEqual(result, operation.zero) {
					t.Fatal("failed operation retried or returned positive evidence", mode)
				}
				if strings.Contains(err.Error(), "SYNTHETIC-CAPABILITY") {
					t.Fatal("unsafe error message")
				}
				if mode == "timeout" {
					if !errors.Is(err, context.DeadlineExceeded) || closes.Load() != 0 {
						t.Fatal("timeout lost or invented response")
					}
					return
				}
				if closes.Load() != 1 {
					t.Fatal("response body not closed exactly once")
				}
				if mode == "429-malformed-close" {
					var remote *CPUHTTPError
					var malformed *json.SyntaxError
					if !errors.As(err, &remote) || remote.Status != 429 || remote.RetryAfter != 2*time.Second || !errors.As(err, &malformed) || remote.Unwrap() != malformed || !errors.Is(err, closeFailure) {
						t.Fatal("remote provenance or independent close sibling lost", err)
					}
				}
				if mode == "500-valid" || mode == "redirect" {
					var remote *CPUHTTPError
					if !errors.As(err, &remote) || remote.Unwrap() != nil {
						t.Fatal("HTTP failure became success or invented decode cause")
					}
				}
				if mode == "read-cancel-close" && (!errors.Is(err, context.Canceled) || !errors.Is(err, readFailure) || !errors.Is(err, closeFailure)) {
					t.Fatal("mixed IO/cancel/close causes lost")
				}
				if mode == "success-close" && !errors.Is(err, closeFailure) {
					t.Fatal("successful decode concealed close failure")
				}
			})
		}
	}
}

func TestCPUInputInspectionRejectsOversizedFilePageWithoutFollowingCursor(t *testing.T) {
	for _, body := range []string{`{"datasetFiles":[{},{},{}],"nextPageToken":"next"}`, `{"datasetFiles":[],"nextPageToken":"` + strings.Repeat("x", 4097) + `"}`} {
		_, input, source := cpuFixture(t)
		var calls atomic.Int64
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); _, _ = io.WriteString(w, body) }))
		p, err := NewCPUHTTP(cpuConfig(server, &input, source))
		if err != nil {
			server.Close()
			t.Fatal(err)
		}
		result, err := p.listCPUInputDatasetFiles(context.Background(), "inputs", "private-data", 7, "", 2)
		server.Close()
		if err == nil || calls.Load() != 1 || !reflect.DeepEqual(result, cpuInputDatasetFiles{}) {
			t.Fatal("oversized page/cursor returned evidence or triggered continuation")
		}
	}
}

func TestCPUInputInspectionRejectsImplicitVersionAndUnboundedPageBeforeIO(t *testing.T) {
	_, input, source := cpuFixture(t)
	var calls atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); _, _ = io.WriteString(w, `{}`) }))
	defer server.Close()
	p, err := NewCPUHTTP(cpuConfig(server, &input, source))
	if err != nil {
		t.Fatal(err)
	}
	for _, request := range []struct {
		owner, slug string
		version     int64
		token       string
		size        int
	}{
		{"inputs", "private-data", 0, "", 1}, {"inputs", "private-data", -1, "", 1},
		{"inputs", "private-data", 7, "", 0}, {"inputs", "private-data", 7, "", MaxOutputEntries + 1},
		{"inputs", "private-data", 7, strings.Repeat("x", 4097), 1}, {"", "private-data", 7, "", 1}, {"inputs/foreign", "private-data", 7, "", 1},
	} {
		if _, err = p.listCPUInputDatasetFiles(context.Background(), request.owner, request.slug, request.version, request.token, request.size); err == nil {
			t.Fatal("invalid explicit file-page request accepted")
		}
	}
	if calls.Load() != 0 {
		t.Fatal("invalid request issued IO")
	}
}
