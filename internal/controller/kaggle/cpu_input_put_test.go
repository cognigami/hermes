package kaggle

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

type cpuInputPUTTransport func(*http.Request) (*http.Response, error)

func (f cpuInputPUTTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func cpuPUTFile(t *testing.T, body string) (*os.File, contracts.Artifact) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "catalog-file")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { file.Close() })
	return file, contracts.Artifact{Digest: contracts.Hash([]byte(body)), Size: int64(len(body)), MediaType: "application/octet-stream"}
}

func TestCPUInputPUTOnceExactBodyWithoutAPICredentialsOrCookies(t *testing.T) {
	for _, body := range []string{"verified bytes", ""} {
		t.Run(body, func(t *testing.T) {
			calls := 0
			jar, err := cookiejar.New(nil)
			if err != nil {
				t.Fatal(err)
			}
			target := "https://upload.synthetic.invalid/owned/SYNTHETIC_CAPABILITY?upload_id=synthetic"
			location, _ := url.Parse(target)
			jar.SetCookies(location, []*http.Cookie{{Name: "private", Value: "synthetic-cookie"}})
			client := &http.Client{Jar: jar, Transport: cpuInputPUTTransport(func(request *http.Request) (*http.Response, error) {
				calls++
				defer request.Body.Close()
				if request.Method != http.MethodPut || request.ContentLength != int64(len(body)) || request.Header.Get("Authorization") != "" || request.Header.Get("Cookie") != "" || request.Header.Get("Content-Type") != "application/octet-stream" || request.Header.Get("Content-Range") != "" {
					t.Error("unexpected upload request metadata")
				}
				data, err := io.ReadAll(request.Body)
				if err != nil || string(data) != body {
					t.Error("authorized body changed", err)
				}
				return &http.Response{StatusCode: http.StatusCreated, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
			})}
			file, artifact := cpuPUTFile(t, body)
			result, err := putCPUInputBlobOnce(context.Background(), client, target, "https://upload.synthetic.invalid", artifact, file)
			if err != nil || result.Status != http.StatusCreated || result.BytesRead != artifact.Size || calls != 1 {
				t.Fatal("one-attempt upload evidence", result, err, calls)
			}
			if _, err = file.Stat(); !errors.Is(err, os.ErrClosed) {
				t.Fatal("owned file remained open", err)
			}
		})
	}
}

func TestCPUInputPUTLocalHTTPSIncludesExplicitZeroLength(t *testing.T) {
	for _, payload := range []string{"verified wire bytes", ""} {
		t.Run(payload, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPut || r.ContentLength != int64(len(payload)) || len(r.TransferEncoding) != 0 || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
					t.Error("whole-file PUT metadata changed")
				}
				body, err := io.ReadAll(r.Body)
				if err != nil || string(body) != payload {
					t.Error("whole-file bytes changed", err)
				}
				w.WriteHeader(http.StatusCreated)
			}))
			defer server.Close()
			file, artifact := cpuPUTFile(t, payload)
			result, err := putCPUInputBlobOnce(context.Background(), server.Client(), server.URL+"/SYNTHETIC_CAPABILITY", server.URL, artifact, file)
			if err != nil || result.Status != http.StatusCreated || result.BytesRead != artifact.Size {
				t.Fatal("local HTTPS PUT failed", result, err)
			}
		})
	}
}

func TestCPUInputPUTRejectsUnapprovedTargetsAndWrongSizeBeforeHTTP(t *testing.T) {
	calls := 0
	client := &http.Client{Transport: cpuInputPUTTransport(func(*http.Request) (*http.Response, error) { calls++; return nil, errors.New("unexpected HTTP") })}
	for _, target := range []string{"http://upload.synthetic.invalid/cap", "https://foreign.synthetic.invalid/cap", "https://user:secret@upload.synthetic.invalid/cap", "https://:443/cap", "https://upload.synthetic.invalid/cap#fragment"} {
		file, artifact := cpuPUTFile(t, "bytes")
		if _, err := putCPUInputBlobOnce(context.Background(), client, target, "https://upload.synthetic.invalid", artifact, file); err == nil {
			t.Fatal("unapproved target accepted")
		}
		if _, err := file.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatal("validation failure leaked owned file")
		}
	}
	file, artifact := cpuPUTFile(t, "bytes")
	artifact.Size++
	if _, err := putCPUInputBlobOnce(context.Background(), client, "https://upload.synthetic.invalid/cap", "https://upload.synthetic.invalid", artifact, file); err == nil || calls != 0 {
		t.Fatal("wrong-size file reached HTTP", err, calls)
	}
}

func TestCPUInputPUTEarlyResponseStopsLateBodyReadsAndKeepsUnknown(t *testing.T) {
	var late io.ReadCloser
	client := &http.Client{Transport: cpuInputPUTTransport(func(request *http.Request) (*http.Response, error) {
		late = request.Body // Deliberately conform to the asynchronous-close allowance.
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
	file, artifact := cpuPUTFile(t, "unconsumed bytes")
	result, err := putCPUInputBlobOnce(context.Background(), client, "https://upload.synthetic.invalid/SYNTHETIC_CAPABILITY", "https://upload.synthetic.invalid", artifact, file)
	if err == nil || result.Status != http.StatusOK || result.BytesRead != 0 {
		t.Fatal("early reply fabricated a complete transfer", result, err)
	}
	var one [1]byte
	if n, readErr := late.Read(one[:]); n != 0 || !errors.Is(readErr, io.ErrClosedPipe) {
		t.Fatal("late transport read reused released source", n, readErr)
	}
	if err = late.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = file.Stat(); !errors.Is(err, os.ErrClosed) {
		t.Fatal("source ownership was not released after reads stopped")
	}
}

func TestCPUInputPUTNoRetriesAndCapabilitySafeErrors(t *testing.T) {
	const target = "https://upload.synthetic.invalid/owned/SYNTHETIC_CAPABILITY"
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusTooManyRequests, http.StatusInternalServerError} {
		calls := 0
		client := &http.Client{Transport: cpuInputPUTTransport(func(request *http.Request) (*http.Response, error) {
			calls++
			request.Body.Close()
			return &http.Response{StatusCode: status, Header: http.Header{"Retry-After": []string{"7"}, "Location": []string{"https://foreign.synthetic.invalid/cap"}}, Body: io.NopCloser(strings.NewReader(target))}, nil
		})}
		file, artifact := cpuPUTFile(t, "bytes")
		result, err := putCPUInputBlobOnce(context.Background(), client, target, "https://upload.synthetic.invalid", artifact, file)
		var remote *CPUHTTPError
		if !errors.As(err, &remote) || remote.Status != status || result.Status != status || calls != 1 || strings.Contains(err.Error(), "SYNTHETIC_CAPABILITY") {
			t.Fatal("response was retried, lost or exposed", result, err, calls)
		}
	}
	cause := errors.Join(context.Canceled, io.ErrUnexpectedEOF)
	client := &http.Client{Transport: cpuInputPUTTransport(func(request *http.Request) (*http.Response, error) {
		request.Body.Close()
		return nil, &url.Error{Op: "Put", URL: target, Err: cause}
	})}
	file, artifact := cpuPUTFile(t, "bytes")
	_, err := putCPUInputBlobOnce(context.Background(), client, target, "https://upload.synthetic.invalid", artifact, file)
	if !errors.Is(err, context.Canceled) || !errors.Is(err, io.ErrUnexpectedEOF) || strings.Contains(err.Error(), "SYNTHETIC_CAPABILITY") {
		t.Fatal("transport causes were dropped or capability exposed", err)
	}
}

func TestCPUInputPUTLocalHTTPSRedirectDoesNotFollowOrSendCookies(t *testing.T) {
	foreignCalls := 0
	foreign := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { foreignCalls++ }))
	defer foreign.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
			t.Error("upload sent API credentials or cookies")
		}
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Location", foreign.URL+"/cap")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	client := server.Client()
	file, artifact := cpuPUTFile(t, "bytes")
	_, err := putCPUInputBlobOnce(context.Background(), client, server.URL+"/SYNTHETIC_CAPABILITY", server.URL, artifact, file)
	if err == nil || foreignCalls != 0 {
		t.Fatal("redirect followed", err, foreignCalls)
	}
}
