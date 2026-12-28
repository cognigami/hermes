package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

// Exercise the actual CPU transport bounds, not a provider listing Size hint:
// real Kaggle listings omit lengths. Bad optional bytes cannot stop the service.
func TestManagedMemoryCPUTransportOversizeIsOptionalWithoutMaskingIO(t *testing.T) {
	for _, mode := range []string{"declared", "chunked", "declared-close", "chunked-read"} {
		t.Run(mode, func(t *testing.T) {
			f, owner, envelope, fixture := memoryCollectionFixture(t, 1)
			entry, _, _ := collectionYieldCandidate(t, fixture, envelope.Bundle.Members[0], 1)
			source, err := f.c.loadManagedCPUSource(context.Background(), *owner.PreparedSource)
			if err != nil {
				t.Fatal(err)
			}
			profile, _ := contracts.Digest(envelope.Bundle.KaggleCPU.Profile)
			input := kaggle.ProvisionedCPUInput{Ref: *owner.Input, BundleDigest: envelope.BundleDigest, ProfileDigest: profile, Inventory: envelope.Bundle.Blobs}
			var selected string
			client := &http.Client{Transport: ciRoundTrip(func(r *http.Request) (*http.Response, error) {
				response := func(status int, body io.ReadCloser) *http.Response {
					return &http.Response{StatusCode: status, Header: make(http.Header), Body: body, ContentLength: -1}
				}
				if r.Method == "GET" && r.URL.Host == "output.synthetic.invalid" {
					if selected == contracts.MemoryDiagnosticsPath {
						reader := bytes.NewReader(bytes.Repeat([]byte("x"), contracts.MaxMemoryDiagnosticsBytes+1))
						var body io.ReadCloser = io.NopCloser(reader)
						if mode == "declared-close" {
							body = &memoryCloseReader{Reader: reader, closeErr: context.Canceled}
						}
						if mode == "chunked-read" {
							body = &memoryTerminalErrorReader{reader: reader}
						}
						out := response(http.StatusOK, body)
						if strings.HasPrefix(mode, "declared") {
							out.ContentLength = contracts.MaxMemoryDiagnosticsBytes + 1
						}
						return out, nil
					}
					return response(http.StatusOK, io.NopCloser(bytes.NewReader(fixture.files[selected]))), nil
				}
				switch {
				case strings.HasSuffix(r.URL.Path, "/ListKernelSessionOutput"):
					body, _ := json.Marshal(map[string]any{"files": []map[string]string{{"fileName": "compact/" + contracts.MemoryDiagnosticsPath}, {"fileName": "compact/" + entry.Path}}})
					return response(http.StatusOK, io.NopCloser(bytes.NewReader(body))), nil
				case strings.HasSuffix(r.URL.Path, "/DownloadKernelOutput"):
					var request struct {
						Owner   string `json:"ownerSlug"`
						Slug    string `json:"kernelSlug"`
						Path    string `json:"filePath"`
						Version int64  `json:"versionNumber"`
					}
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Owner != owner.Execution.Owner || request.Slug != owner.Execution.Slug || request.Version != owner.Execution.Version {
						t.Error("original exact output identity changed", err)
					}
					selected = strings.TrimPrefix(request.Path, "compact/")
					out := response(http.StatusFound, io.NopCloser(strings.NewReader("")))
					out.Header.Set("Location", "https://output.synthetic.invalid/download")
					return out, nil
				}
				return response(http.StatusNotFound, io.NopCloser(strings.NewReader(""))), nil
			})}
			provider, err := kaggle.NewCPUHTTP(kaggle.CPUHTTPConfig{Endpoint: "https://api.synthetic.invalid", Client: client, Authorize: func(*http.Request) error { return nil }, QualifiedInput: &input, Source: source, MaxSourceBytes: kaggle.MaxPreparedSourceBytes, MaxOutputBytes: 1 << 20, Owner: owner.Execution.Owner, Slug: owner.Execution.Slug, KnownExecution: owner.Execution, DownloadOrigins: []string{"https://output.synthetic.invalid"}})
			if err != nil {
				t.Fatal(err)
			}
			msDue(t, f.c, owner.ID)
			claim, action, err := f.c.managedClaimOwner(context.Background(), fixedCPUPlannedKind, owner.ID)
			if err != nil || action != "collect" {
				t.Fatal(action, err)
			}
			_, collectErr := f.c.CollectManagedOutputs(context.Background(), claim, provider)
			out, stepErr := f.c.managedFinish(context.Background(), claim, nil, collectErr)
			if mode == "declared" || mode == "chunked" {
				if stepErr != nil {
					t.Fatal("clean optional size rejection became service failure", stepErr)
				}
			} else if mode == "declared-close" {
				if !errors.Is(stepErr, context.Canceled) || managedCPUCommittedPending(stepErr) {
					t.Fatal("independent Close failure was masked", stepErr)
				}
			} else if !errors.Is(stepErr, io.ErrUnexpectedEOF) || !managedCPUCommittedPending(stepErr) {
				t.Fatal("remote read failure lost existing operational provenance", stepErr)
			}
			ack, err := f.c.FiniteAcknowledgment(context.Background(), owner.BundleDigest)
			if err != nil || finiteRawCount(ack) != 1 || out.collectionPage != nil {
				t.Fatal("oversized diagnostic held scientific sibling/page", err, stepErr)
			}
			var blockers int
			if err = f.c.db.QueryRow("SELECT count(*) FROM managed_collection_blocks WHERE owner_id=?", owner.ID).Scan(&blockers); err != nil || blockers != 0 {
				t.Fatal("diagnostic size created scientific overlap evidence", err)
			}
		})
	}
}

type memoryTerminalErrorReader struct{ reader *bytes.Reader }

func (r *memoryTerminalErrorReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if n > 0 && r.reader.Len() == 0 {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}
func (r *memoryTerminalErrorReader) Close() error { return nil }
