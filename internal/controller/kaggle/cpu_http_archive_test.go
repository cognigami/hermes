package kaggle

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"hermes/internal/contracts"
)

type archiveTestTransport func(*http.Request) (*http.Response, error)

func (f archiveTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type archiveTestBody struct {
	io.Reader
	closed   atomic.Int32
	closeErr error
}

func (b *archiveTestBody) Close() error { b.closed.Add(1); return b.closeErr }

func archiveTestRef() Ref { return Ref{Owner: "owner", Slug: "original", Version: 7, Private: true} }
func archiveTestResponse(status int, body io.ReadCloser) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: body, ContentLength: -1}
}
func archiveTestProvider(t *testing.T, transport archiveTestTransport, change func(*CPUHTTPConfig)) *CPUHTTP {
	t.Helper()
	ref := archiveTestRef()
	cfg := CPUHTTPConfig{
		Endpoint: "https://api.invalid", Client: &http.Client{Transport: transport},
		Authorize: func(r *http.Request) error {
			r.Header.Set("Authorization", "Bearer synthetic-api-auth")
			r.Header.Set("Cookie", "synthetic-api-session=present")
			return nil
		},
		MaxSourceBytes: MaxPreparedSourceBytes, MaxOutputBytes: 1,
		Owner: ref.Owner, Slug: ref.Slug, KnownExecution: &ref,
		DownloadOrigins: []string{"https://download.invalid"},
	}
	if change != nil {
		change(&cfg)
	}
	p, err := NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCPUHTTPArchiveExactDTOAndCredentialFreeFreshDownload(t *testing.T) {
	var calls int
	var bodies []*archiveTestBody
	p := archiveTestProvider(t, func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.Host == "api.invalid" {
			if r.Method != "POST" || r.URL.Path != "/v1/kernels.KernelsApiService/DownloadKernelOutput" || r.Header.Get("Authorization") != "Bearer synthetic-api-auth" {
				t.Fatal("wrong archive API operation/auth")
			}
			var request map[string]any
			if err := contracts.Decode(r.Body, &request); err != nil {
				t.Fatal(err)
			}
			if len(request) != 3 || request["ownerSlug"] != "owner" || request["kernelSlug"] != "original" || request["versionNumber"] != float64(7) {
				t.Fatal("archive request lost exact identity or included filePath", request)
			}
			body := &archiveTestBody{Reader: strings.NewReader("")}
			bodies = append(bodies, body)
			response := archiveTestResponse(302, body)
			response.Header.Set("Location", "https://download.invalid/PRIVATE-CAPABILITY?signature=PRIVATE")
			return response, nil
		}
		if r.Method != "GET" || r.URL.Host != "download.invalid" || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.Header.Get("Accept-Encoding") != "identity" {
			t.Fatal("download changed target/encoding or leaked credentials")
		}
		body := &archiveTestBody{Reader: strings.NewReader("archive")}
		bodies = append(bodies, body)
		return archiveTestResponse(200, body), nil
	}, func(cfg *CPUHTTPConfig) {
		jar, _ := cookiejar.New(nil)
		for _, origin := range []string{"https://api.invalid", "https://download.invalid"} {
			u, _ := url.Parse(origin)
			jar.SetCookies(u, []*http.Cookie{{Name: "ambient-cookie", Value: "synthetic"}})
		}
		cfg.Client.Jar = jar
	})
	for i := 0; i < 2; i++ {
		reader, err := p.OpenOutputArchive(context.Background(), archiveTestRef(), 7)
		if err != nil {
			t.Fatal(err)
		}
		body, readErr := io.ReadAll(reader)
		if err = errors.Join(readErr, reader.Close()); err != nil || string(body) != "archive" {
			t.Fatal("archive inherited per-file cap or failed", err)
		}
	}
	if calls != 4 {
		t.Fatal("archive reused a capability or retried", calls)
	}
	for _, body := range bodies {
		if body.closed.Load() != 1 {
			t.Fatal("response ownership not closed once", body.closed.Load())
		}
	}
}

func TestCPUHTTPArchiveRefAndLimitRefusalsBeforeRPC(t *testing.T) {
	for _, mode := range []string{"no-known", "version", "owner", "slug", "public", "zero-version", "zero-limit", "negative-limit", "overflow-limit", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			calls := 0
			p := archiveTestProvider(t, func(*http.Request) (*http.Response, error) { calls++; return nil, errors.New("unexpected request") }, func(cfg *CPUHTTPConfig) {
				if mode == "no-known" {
					cfg.KnownExecution = nil
				}
			})
			ref, limit := archiveTestRef(), int64(100)
			switch mode {
			case "version":
				ref.Version++
			case "owner":
				ref.Owner = "foreign"
			case "slug":
				ref.Slug = "foreign"
			case "public":
				ref.Private = false
			case "zero-version":
				ref.Version = 0
			case "zero-limit":
				limit = 0
			case "negative-limit":
				limit = -1
			case "overflow-limit":
				limit = math.MaxInt64
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "canceled" {
				cancel()
			}
			if reader, err := p.OpenOutputArchive(ctx, ref, limit); err == nil {
				reader.Close()
				t.Fatal("invalid archive request accepted")
			}
			if calls != 0 {
				t.Fatal("refused request reached provider", calls)
			}
		})
	}
}

func TestCPUHTTPArchiveRejectsUnsafeOrRepeatedRedirect(t *testing.T) {
	for _, location := range []string{"http://download.invalid/PRIVATE", "https://foreign.invalid/PRIVATE", "https://user:PRIVATE@download.invalid/x", "https://download.invalid/x#PRIVATE", "/relative/PRIVATE", "https://download.invalid/PRIVATE"} {
		t.Run(location, func(t *testing.T) {
			calls := 0
			p := archiveTestProvider(t, func(r *http.Request) (*http.Response, error) {
				calls++
				response := archiveTestResponse(302, &archiveTestBody{Reader: strings.NewReader("")})
				if r.URL.Host == "api.invalid" {
					response.Header.Set("Location", location)
				} else {
					response.Header.Set("Location", "https://foreign.invalid/PRIVATE")
				}
				return response, nil
			}, nil)
			reader, err := p.OpenOutputArchive(context.Background(), archiveTestRef(), 100)
			if err == nil {
				reader.Close()
				t.Fatal("unsafe redirect accepted")
			}
			if strings.Contains(err.Error(), "PRIVATE") {
				t.Fatal("capability exposed in error")
			}
			expected := 1
			if location == "https://download.invalid/PRIVATE" {
				expected = 2
			}
			if calls != expected {
				t.Fatal("redirect followed or unexpected request", calls)
			}
		})
	}
}

func TestCPUHTTPArchiveEncodingAndEntityBounds(t *testing.T) {
	for _, mode := range []string{"gzip-http", "other-http", "multiple-http", "already-uncompressed", "declared-oversize", "unknown-oversize", "understated-oversize"} {
		t.Run(mode, func(t *testing.T) {
			body := &archiveTestBody{Reader: strings.NewReader("four")}
			p := archiveTestProvider(t, func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "api.invalid" {
					response := archiveTestResponse(301, io.NopCloser(strings.NewReader("")))
					response.Header.Set("Location", "https://download.invalid/PRIVATE")
					return response, nil
				}
				response := archiveTestResponse(200, body)
				switch mode {
				case "gzip-http":
					response.Header.Set("Content-Encoding", "gzip")
				case "other-http":
					response.Header.Set("Content-Encoding", "br")
				case "multiple-http":
					response.Header.Add("Content-Encoding", "identity")
					response.Header.Add("Content-Encoding", "gzip")
				case "already-uncompressed":
					response.Uncompressed = true
				case "declared-oversize":
					response.ContentLength = 4
				case "understated-oversize":
					response.ContentLength = 2
				}
				return response, nil
			}, nil)
			reader, err := p.OpenOutputArchive(context.Background(), archiveTestRef(), 3)
			if reader != nil {
				data, readErr := io.ReadAll(reader)
				err = errors.Join(err, readErr, reader.Close())
				if len(data) > 4 {
					t.Fatal("unbounded archive stream")
				}
			}
			if err == nil || body.closed.Load() != 1 {
				t.Fatal("invalid encoding/oversize or ownership accepted", err, body.closed.Load())
			}
		})
	}
}

func TestCPUHTTPArchiveTGZEntityIsNotHTTPContentEncoding(t *testing.T) {
	var packed bytes.Buffer
	gzipWriter := gzip.NewWriter(&packed)
	tarWriter := tar.NewWriter(gzipWriter)
	if err := tarWriter.WriteHeader(&tar.Header{Name: "compact/bundle.json", Mode: 0600, Size: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := tarWriter.Write([]byte("{}")); err != nil {
		t.Fatal(err)
	}
	if err := tarWriter.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gzipWriter.Close(); err != nil {
		t.Fatal(err)
	}
	p := archiveTestProvider(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "api.invalid" {
			response := archiveTestResponse(302, io.NopCloser(strings.NewReader("")))
			response.Header.Set("Location", "https://download.invalid/PRIVATE")
			return response, nil
		}
		response := archiveTestResponse(200, io.NopCloser(bytes.NewReader(packed.Bytes())))
		response.Header.Set("Content-Type", "application/gzip")
		response.Header.Set("Content-Encoding", "identity")
		return response, nil
	}, nil)
	reader, err := p.OpenOutputArchive(context.Background(), archiveTestRef(), int64(packed.Len()))
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(reader)
	if err = errors.Join(readErr, reader.Close()); err != nil || !bytes.Equal(got, packed.Bytes()) {
		t.Fatal("archive entity was decompressed by transport", err)
	}
}

type archiveFailedRead struct{ err error }

func (r archiveFailedRead) Read([]byte) (int, error) { return 0, r.err }

func TestCPUHTTPArchiveErrorsRemainPrivateAndKeepIndependentClose(t *testing.T) {
	for _, mode := range []string{"api-transport", "download-transport", "api-close", "api-status", "download-status", "read-close", "truncated-close", "oversize-close"} {
		t.Run(mode, func(t *testing.T) {
			private := errors.New("https://download.invalid/PRIVATE-CAPABILITY?token=PRIVATE")
			closeFailure := errors.New("independent synthetic close failure")
			body := &archiveTestBody{Reader: strings.NewReader("")}
			p := archiveTestProvider(t, func(r *http.Request) (*http.Response, error) {
				if r.URL.Host == "api.invalid" {
					if mode == "api-transport" {
						return nil, private
					}
					response := archiveTestResponse(302, io.NopCloser(strings.NewReader("")))
					response.Header.Set("Location", "https://download.invalid/PRIVATE")
					if mode == "api-close" || mode == "api-status" {
						body.closeErr = closeFailure
						response.Body = body
						if mode == "api-status" {
							response.StatusCode = 429
						}
					}
					return response, nil
				}
				if mode == "download-transport" {
					return nil, private
				}
				body.closeErr = closeFailure
				response := archiveTestResponse(200, body)
				switch mode {
				case "download-status":
					response.StatusCode = 429
				case "oversize-close":
					response.ContentLength = 101
				case "read-close":
					body.Reader = archiveFailedRead{private}
				case "truncated-close":
					body.Reader = archiveFailedRead{io.ErrUnexpectedEOF}
				}
				return response, nil
			}, nil)
			reader, err := p.OpenOutputArchive(context.Background(), archiveTestRef(), 100)
			if reader != nil {
				_, readErr := io.ReadAll(reader)
				err = errors.Join(err, readErr, reader.Close())
			}
			if err == nil || strings.Contains(err.Error(), "PRIVATE") {
				t.Fatal("archive error leaked capability or disappeared")
			}
			if mode == "api-transport" || mode == "download-transport" || mode == "read-close" {
				if !errors.Is(err, private) {
					t.Fatal("private classification cause lost")
				}
			}
			if mode != "api-transport" && mode != "download-transport" {
				if !errors.Is(err, closeFailure) || body.closed.Load() != 1 {
					t.Fatal("independent close failure lost", err)
				}
			}
			if mode == "truncated-close" && !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatal("truncated response identity lost", err)
			}
			if mode == "api-status" || mode == "download-status" {
				var remote *CPUHTTPError
				if !errors.As(err, &remote) || remote.Status != 429 {
					t.Fatal("HTTP status lost", err)
				}
			}
		})
	}
}

type archiveHeldBody struct {
	closed chan struct{}
	once   sync.Once
}

func (b *archiveHeldBody) Read([]byte) (int, error) { <-b.closed; return 0, context.Canceled }
func (b *archiveHeldBody) Close() error             { b.once.Do(func() { close(b.closed) }); return nil }

func TestCPUHTTPArchiveCancellationClosesOwnedStream(t *testing.T) {
	body := &archiveHeldBody{closed: make(chan struct{})}
	p := archiveTestProvider(t, func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == "api.invalid" {
			response := archiveTestResponse(302, io.NopCloser(strings.NewReader("")))
			response.Header.Set("Location", "https://download.invalid/PRIVATE")
			return response, nil
		}
		return archiveTestResponse(200, body), nil
	}, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader, err := p.OpenOutputArchive(ctx, archiveTestRef(), 100)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-body.closed:
	case <-time.After(time.Second):
		t.Fatal("archive response survived cancellation")
	}
	_, readErr := io.ReadAll(reader)
	if err = errors.Join(readErr, reader.Close()); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation identity lost", err)
	}
	if err = reader.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCPUHTTPArchiveDoesNotRelaxPerFilePathOrLimit(t *testing.T) {
	calls := 0
	p := archiveTestProvider(t, func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.Host == "api.invalid" {
			var request struct {
				OwnerSlug     string `json:"ownerSlug"`
				KernelSlug    string `json:"kernelSlug"`
				VersionNumber int64  `json:"versionNumber"`
				FilePath      string `json:"filePath"`
			}
			if err := contracts.Decode(r.Body, &request); err != nil || request.FilePath != "compact/blobs/"+contracts.Hash([]byte("result")) {
				t.Fatal("ordinary output path changed", err)
			}
			response := archiveTestResponse(302, io.NopCloser(strings.NewReader("")))
			response.Header.Set("Location", "https://download.invalid/PRIVATE")
			return response, nil
		}
		if r.Header.Get("Accept-Encoding") != "" {
			t.Fatal("archive encoding policy changed ordinary output")
		}
		return archiveTestResponse(200, io.NopCloser(strings.NewReader("long"))), nil
	}, func(cfg *CPUHTTPConfig) { _, _, cfg.Source = cpuFixture(t) })
	for _, path := range []string{"", "../foreign", "arbitrary.zip"} {
		if reader, err := p.OpenOutput(context.Background(), archiveTestRef(), path); err == nil {
			reader.Close()
			t.Fatal("archive bypass weakened logical output validation")
		}
	}
	if calls != 0 {
		t.Fatal("invalid ordinary path reached provider")
	}
	reader, err := p.OpenOutput(context.Background(), archiveTestRef(), "blobs/"+contracts.Hash([]byte("result")))
	if err != nil {
		t.Fatal(err)
	}
	data, readErr := io.ReadAll(reader)
	if err = errors.Join(readErr, reader.Close()); err == nil || len(data) > 2 {
		t.Fatal("ordinary per-file bound changed", err)
	}
}
