package kaggle

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

type diagnosticSizeTransport func(*http.Request) (*http.Response, error)

func (f diagnosticSizeTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type diagnosticSizeBody struct {
	data              []byte
	readErr, closeErr error
	reads, closes     int
}

func (b *diagnosticSizeBody) Read(dst []byte) (int, error) {
	b.reads++
	n := copy(dst, b.data)
	b.data = b.data[n:]
	if len(b.data) == 0 {
		if b.readErr != nil {
			return n, b.readErr
		}
		if n == 0 {
			return 0, io.EOF
		}
	}
	return n, nil
}
func (b *diagnosticSizeBody) Close() error {
	b.closes++
	return b.closeErr
}

func TestCleanCPUDiagnosticSizeErrorRequiresOnlyActualSizeLeaves(t *testing.T) {
	bound := &CPUDiagnosticSizeError{}
	var absent *CPUDiagnosticSizeError
	local := errors.New("independent local failure")
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{bound, true},
		{errors.Join(bound), true},
		{errors.Join(bound, errors.Join(&CPUDiagnosticSizeError{}, bound)), true},
		{nil, false},
		{absent, false},
		{local, false},
		{errors.Join(bound, local), false},
		{errors.Join(bound, io.EOF), false},
		{errors.Join(bound, io.ErrUnexpectedEOF), false},
		{errors.Join(bound, context.Canceled), false},
		{errors.Join(bound, cpuResponseCloseError(local)), false},
		{errors.Join(bound, cpuResponseReadError(io.ErrUnexpectedEOF)), false},
		{&CPUResponseReadError{cause: bound}, false},
		{&CPUResponseCloseError{cause: bound}, false},
		{fmt.Errorf("local context: %w", bound), false},
	} {
		if got := IsCleanCPUDiagnosticSizeError(tc.err); got != tc.want {
			t.Fatal("size-only classification lost independent provenance")
		}
	}
}

func TestCPUOutputDiagnosticSizeErrorsPreserveReadAndCloseProvenance(t *testing.T) {
	localClose := errors.New("independent synthetic Close failure")
	localRead := errors.New("synthetic private read cause PRIVATE-CAPABILITY")
	for _, output := range []string{"diagnostic", "science", "archive"} {
		for _, tc := range []struct {
			name              string
			declared          bool
			readErr, closeErr error
		}{
			{"declared-clean", true, nil, nil},
			{"declared-close", true, nil, localClose},
			{"chunked-clean", false, nil, nil},
			{"chunked-final-eof", false, io.EOF, nil},
			{"chunked-unexpected-eof", false, io.ErrUnexpectedEOF, nil},
			{"chunked-canceled", false, context.Canceled, nil},
			{"chunked-read", false, localRead, nil},
			{"chunked-joined-read", false, errors.Join(io.EOF, localRead), nil},
			{"chunked-close", false, nil, localClose},
			{"chunked-read-close", false, io.ErrUnexpectedEOF, localClose},
		} {
			t.Run(output+"/"+tc.name, func(t *testing.T) {
				_, input, source := cpuFixture(t)
				if output == "diagnostic" {
					binding := source.Binding
					binding.MemoryDiagnosticsVersion = contracts.MemoryDiagnosticsVersion
					_, body, _ := strings.Cut(source.Text, "\n")
					var err error
					source, err = BindCPUPreparedSource(binding, body)
					if err != nil {
						t.Fatal(err)
					}
				}
				body := &diagnosticSizeBody{data: []byte("four"), readErr: tc.readErr, closeErr: tc.closeErr}
				client := &http.Client{Transport: diagnosticSizeTransport(func(r *http.Request) (*http.Response, error) {
					switch r.URL.Path {
					case "/v1/kernels.KernelsApiService/DownloadKernelOutput":
						return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": []string{"https://synthetic.invalid/download"}}, Body: io.NopCloser(strings.NewReader(""))}, nil
					case "/download":
						length := int64(-1)
						if tc.declared {
							length = 4
						}
						return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: body, ContentLength: length}, nil
					default:
						t.Error("unexpected synthetic output operation")
						return nil, errors.New("unexpected synthetic operation")
					}
				})}
				ref := Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}
				provider, err := NewCPUHTTP(CPUHTTPConfig{Endpoint: "https://synthetic.invalid", Client: client, Authorize: func(*http.Request) error { return nil }, QualifiedInput: &input, Source: source, KnownExecution: &ref, MaxSourceBytes: MaxPreparedSourceBytes, MaxOutputBytes: 3, Owner: "owner", Slug: "planned-private"})
				if err != nil {
					t.Fatal(err)
				}
				var stream io.ReadCloser
				if output == "archive" {
					stream, err = provider.OpenOutputArchive(context.Background(), ref, 3)
				} else {
					name := "bundle.json"
					if output == "diagnostic" {
						name = contracts.MemoryDiagnosticsPath
					}
					stream, err = provider.OpenOutput(context.Background(), ref, name)
				}
				if stream != nil {
					_, readErr := io.ReadAll(stream)
					err = errors.Join(err, readErr, stream.Close())
				}
				if err == nil || body.closes != 1 || tc.declared && body.reads != 0 {
					t.Fatal("limit rejection lost bound/owned cleanup boundary")
				}
				var size *CPUDiagnosticSizeError
				if errors.As(err, &size) != (output == "diagnostic") {
					t.Fatal("diagnostic size classification changed scientific/archive policy")
				}
				wantClean := output == "diagnostic" && tc.closeErr == nil && (tc.declared || tc.readErr == nil || tc.readErr == io.EOF)
				if IsCleanCPUDiagnosticSizeError(err) != wantClean {
					t.Fatal("mixed size failure was accepted as optional no-op")
				}
				if tc.closeErr != nil && !errors.Is(err, tc.closeErr) {
					t.Fatal("size rejection hid independent Close failure")
				}
				if output == "diagnostic" && !tc.declared && tc.readErr != nil && tc.readErr != io.EOF {
					var remoteRead *CPUResponseReadError
					if !errors.As(err, &remoteRead) || !errors.Is(err, tc.readErr) {
						t.Fatal("size overflow hid original response Read failure")
					}
				}
				if strings.Contains(err.Error(), "PRIVATE-CAPABILITY") {
					t.Fatal("diagnostic size/read projection exposed private response details")
				}
			})
		}
	}
}
