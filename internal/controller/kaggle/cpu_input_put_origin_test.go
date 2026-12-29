package kaggle

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
)

// This reader returns an error together with the final source bytes, testing
// that a complete byte count cannot conceal a local failure replaced by Do.
type cpuInputFinalErrorReader struct {
	data []byte
	err  error
}

func (r *cpuInputFinalErrorReader) Read(p []byte) (int, error) {
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, r.err
	}
	return n, nil
}

func TestCPUInputPUTFailureOrigins(t *testing.T) {
	scratch := os.Getenv("HERMES_TEST_CPU_INPUT_OUTAGE_TMPDIR")
	if scratch != "" && (os.TempDir() != scratch || os.Getenv("GOTMPDIR") != scratch) {
		t.Fatal("fixture/build temp roots differ from the explicitly owned scratch directory")
	}
	independent := errors.New("PRIVATE-CAPABILITY independent failure")
	for _, tc := range []struct {
		name          string
		doErr         error
		sourceErr     error
		shortFile     bool
		partial       bool
		noRead        bool
		empty         bool
		closeFile     bool
		responseClose error
		status        int
		wantEOF       bool
		wantLocal     bool
	}{
		{name: "full-EOF", doErr: io.EOF, wantEOF: true},
		{name: "full-UnexpectedEOF", doErr: io.ErrUnexpectedEOF, wantEOF: true},
		{name: "empty-source-EOF", doErr: io.EOF, empty: true, wantEOF: true},
		{name: "zero-consumed-generic-Do-error", doErr: independent, noRead: true},
		{name: "partial-generic-Do-error", doErr: independent, partial: true},
		{name: "full-generic-Do-error", doErr: independent},
		{name: "EOF-joined-unknown", doErr: errors.Join(io.EOF, independent)},
		{name: "EOF-joined-cancellation", doErr: errors.Join(io.EOF, context.Canceled)},
		{name: "partial-EOF", doErr: io.EOF, partial: true},
		{name: "short-source-Do-EOF", doErr: io.EOF, shortFile: true, wantLocal: true},
		{name: "short-source-Do-success", shortFile: true, status: 201, wantLocal: true},
		{name: "full-source-error-Do-EOF", doErr: io.EOF, sourceErr: io.ErrUnexpectedEOF, wantLocal: true},
		{name: "full-source-error-Do-success", sourceErr: io.ErrUnexpectedEOF, status: 201, wantLocal: true},
		{name: "EOF-independent-file-close", doErr: io.EOF, closeFile: true, wantEOF: true, wantLocal: true},
		{name: "HTTP503", status: 503},
		{name: "HTTP503-close-EOF", status: 503, responseClose: io.EOF, wantLocal: true},
		{name: "HTTP201-close-canceled", status: 201, responseClose: context.Canceled, wantLocal: true},
		{name: "ordinary-cancellation", doErr: context.Canceled},
		{name: "success", status: 201},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := "verified synthetic source"
			if tc.empty {
				payload = ""
			}
			file, artifact := cpuPUTFile(t, payload)
			if scratch != "" && !strings.HasPrefix(file.Name(), scratch+string(os.PathSeparator)) {
				t.Fatal("synthetic source escaped the explicitly owned scratch root")
			}
			calls := 0
			client := &http.Client{Transport: cpuInputPUTTransport(func(request *http.Request) (*http.Response, error) {
				calls++
				if tc.shortFile {
					// Stat already checked the original size; only this fixture's
					// owned file is truncated, before any source read.
					if err := os.Truncate(file.Name(), 0); err != nil {
						t.Fatal(err)
					}
				}
				if tc.sourceErr != nil {
					// Inject at the reader boundary, behind the real source guard.
					request.Body.(*cpuInputBody).source = &cpuInputFinalErrorReader{data: []byte(payload), err: tc.sourceErr}
				}
				var readErr error
				if tc.partial {
					_, readErr = io.CopyN(io.Discard, request.Body, 1)
				} else if !tc.noRead {
					_, readErr = io.Copy(io.Discard, request.Body)
				}
				if (readErr != nil) != (tc.shortFile || tc.sourceErr != nil) {
					t.Error("unexpected synthetic source-read outcome")
				}
				if err := request.Body.Close(); err != nil {
					t.Error("request close failed")
				}
				if tc.closeFile {
					if err := file.Close(); err != nil {
						t.Fatal(err)
					}
				}
				if tc.doErr != nil {
					// Deliberately replace a source-read error in the relevant
					// cases: the owner must retain it independently of Do.
					return nil, tc.doErr
				}
				body := cpuStageCloseBody{ReadCloser: io.NopCloser(strings.NewReader("")), err: tc.responseClose}
				return &http.Response{StatusCode: tc.status, Header: make(http.Header), Body: body}, nil
			})}
			result, err := putCPUInputBlobOnce(context.Background(), client, "https://upload.synthetic.invalid/PRIVATE-CAPABILITY", "https://upload.synthetic.invalid", artifact, file)
			var incomplete *CPUInputPUTEOFError
			var local *CPUInputLocalError
			if errors.As(err, &incomplete) != tc.wantEOF || errors.As(err, &local) != tc.wantLocal || calls != 1 || result.Status != tc.status {
				t.Fatal("PUT lost exact source/transport/cleanup origin or repeated IO")
			}
			wantBytes := artifact.Size
			if tc.partial {
				wantBytes = 1
			} else if tc.shortFile {
				wantBytes = 0
			}
			if tc.noRead {
				wantBytes = 0
			}
			if result.BytesRead != wantBytes {
				t.Fatal("source accounting changed")
			}
			if result.DoError != (tc.doErr != nil) || result.EOFQualified != tc.wantEOF || result.SourceError != (tc.shortFile || tc.sourceErr != nil) || result.FileCloseError != tc.closeFile || result.ResponseCloseError != (tc.responseClose != nil) {
				t.Fatal("diagnostic facts lost their owning source/Do/cleanup boundaries")
			}
			for _, cause := range []error{tc.doErr, tc.sourceErr, tc.responseClose} {
				if cause != nil && !errors.Is(err, cause) {
					t.Fatal("independent cause was lost")
				}
			}
			if tc.shortFile && !errors.Is(err, io.EOF) || tc.closeFile && !errors.Is(err, os.ErrClosed) {
				t.Fatal("local file failure was lost")
			}
			if tc.name == "success" && err != nil || tc.name != "success" && err == nil {
				t.Fatal("success/failure disposition changed")
			}
			if err != nil && strings.Contains(err.Error(), "PRIVATE-CAPABILITY") {
				t.Fatal("PUT error exposed a capability or underlying cause")
			}
			if _, err := file.Stat(); !errors.Is(err, os.ErrClosed) {
				t.Fatal("owned source remained open")
			}
		})
	}
}
