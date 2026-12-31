package controller

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

func ScenarioManagedStatusHTTPPrivateCheckpointAndReadOnlyOperatorBoundary(t *testing.T, constructors HTTPConstructors) {
	f, claimed, _ := cpuCheckpointFixture(t)
	ctx := context.Background()
	checkpoint := cpuCheckpointPrepare(t, f, claimed)
	checkpoint.Uploads[0].Started = true
	var err error
	checkpoint, err = f.c.saveManagedCPUInput(ctx, claimed, checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	const sentinel = "MANAGED-STATUS-PRIVATE-CAPABILITY"
	checkpoint.Uploads[0].Token = sentinel
	checkpoint.Uploads[0].CreateURL = "https://synthetic.invalid/" + sentinel + "?cap=" + sentinel
	checkpoint, err = f.c.saveManagedCPUInput(ctx, claimed, checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	before, err := f.c.ManagedSession(ctx, claimed.ID)
	if err != nil {
		t.Fatal(err)
	}
	catalogCount := ingressCount(t, f.c, "artifacts")
	var opens atomic.Int64
	f.c.store.TestObserveOpen = func(string) { opens.Add(1) }
	wire := fcpWire(t, constructors.Plain(f.c))
	path := "/v1/managed-sessions/" + url.PathEscape(claimed.ID)
	for i := 0; i < 2; i++ {
		var body json.RawMessage
		if err := wire.operator.Do(ctx, http.MethodGet, path, nil, &body); err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(body, []byte(sentinel)) || bytes.Contains(body, []byte("input_stage")) || bytes.Contains(body, []byte("create_url")) || bytes.Contains(body, []byte("uploads")) {
			t.Fatal("private checkpoint escaped public managed status")
		}
		if !bytes.Equal(bytes.TrimSpace(body), encoded(before)) {
			t.Fatal("HTTP changed the existing public owner metadata")
		}
	}
	fcpStatus(t, wire.generatedWorker.Do(ctx, http.MethodGet, path, nil, nil), http.StatusForbidden)
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodHead} {
		req, err := http.NewRequestWithContext(ctx, method, wire.server.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := wire.operator.HTTP.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusMethodNotAllowed || response.Header.Get("Allow") != http.MethodGet {
			t.Fatal("method was not restricted to GET", method, response.StatusCode)
		}
	}
	for _, invalid := range []string{"/v1/managed-sessions", "/v1/managed-sessions/", "/v1/managed-sessions/" + strings.Repeat("x", 257), "/v1/managed-sessions/nested/id", "/v1/managed-sessions/%2F", "/v1/managed-sessions/%00", "/v1/managed-sessions/%0A"} {
		fcpStatus(t, wire.operator.Do(ctx, http.MethodGet, invalid, nil, nil), http.StatusBadRequest)
	}
	fcpStatus(t, wire.operator.Do(ctx, http.MethodGet, "/v1/managed-sessions/missing", nil, nil), http.StatusNotFound)
	fcpStatus(t, wire.operator.Do(ctx, http.MethodGet, "/v1/managed-sessions-other", nil, nil), http.StatusNotFound)
	// A certificate name without a verified chain is not operator authority.
	for _, state := range []*tls.ConnectionState{nil, {PeerCertificates: []*x509.Certificate{{Subject: pkix.Name{CommonName: "operator"}}}}} {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.TLS = state
		w := httptest.NewRecorder()
		constructors.Plain(f.c).ServeHTTP(w, r)
		if w.Code != http.StatusUnauthorized {
			t.Fatal("raw/unverified TLS admitted", w.Code)
		}
	}
	if response, err := wire.server.Client().Get(wire.server.URL + path); err == nil {
		response.Body.Close()
		t.Fatal("server accepted TLS without a client certificate")
	}
	after, err := f.c.ManagedSession(ctx, claimed.ID)
	if err != nil || !bytes.Equal(encoded(before), encoded(after)) {
		t.Fatal("status changed owner phase, revision or active claim", err)
	}
	if opens.Load() != 0 || ingressCount(t, f.c, "artifacts") != catalogCount {
		t.Fatal("metadata status opened/published a payload", opens.Load())
	}
	// The private audit deliberately reads its retained manifest; keep it
	// outside the HTTP metadata-only open measurement above.
	privateAfter, err := f.c.loadManagedCPUInput(ctx, claimed)
	if err != nil || !bytes.Equal(encoded(checkpoint), encoded(privateAfter)) {
		t.Fatal("status changed original private input checkpoint", err)
	}
}

func ScenarioManagedStatusHTTPPreservesSourceCandidateExecutionAndSafeError(t *testing.T, constructors HTTPConstructors) {
	f := cmNew(t)
	ctx := context.Background()
	owner, err := cmAdvance(t, f.f.c, f, f.setup, f.f.c.CollectManagedOutputs)
	if err != nil || owner.PreparedSource == nil || owner.Phase != ManagedStaged {
		t.Fatal("fixture source was not pinned", err)
	}
	owner, err = cmAdvance(t, f.f.c, f, f.setup, f.f.c.CollectManagedOutputs)
	if err == nil || owner.Phase != ManagedSubmitting || owner.LastError == "" || owner.CandidateExecution == nil || owner.CandidateExecution.Version != 7 || owner.Execution != nil {
		t.Fatal("fixture did not retain exact uncertain execution", err)
	}
	wire := fcpWire(t, constructors.Plain(f.f.c))
	path := "/v1/managed-sessions/" + url.PathEscape(owner.ID)
	assertStatus := func(want ManagedSession) {
		t.Helper()
		saves, gets, blobs := f.saves.Load(), f.gets.Load(), f.blobReads.Load()
		var got ManagedSession
		if err := wire.operator.Do(ctx, http.MethodGet, path, nil, &got); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(encoded(got), encoded(want)) {
			t.Fatal("operator status lost phase/error/source or exact execution metadata")
		}
		if f.saves.Load() != saves || f.gets.Load() != gets || f.blobReads.Load() != blobs {
			t.Fatal("status performed provider work")
		}
	}
	assertStatus(owner)
	f.correlate.Store(1)
	owner, err = cmAdvance(t, f.f.c, f, f.setup, f.f.c.CollectManagedOutputs)
	if err != nil || owner.Phase != ManagedRunning || owner.Execution == nil || owner.Execution.Version != 7 {
		t.Fatal("fixture exact correlation failed", err)
	}
	assertStatus(owner)
	if err := f.f.c.Close(); err != nil {
		t.Fatal(err)
	}
	// A hard metadata-store failure must remain a loud 500, never 404/empty JSON.
	// Its response must not echo a caller-supplied target or store error detail.
	r := httptest.NewRequest(http.MethodGet, "/v1/managed-sessions/PRIVATE-TARGET-SENTINEL", nil)
	operator := &x509.Certificate{Subject: pkix.Name{CommonName: "operator"}}
	r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{operator}, VerifiedChains: [][]*x509.Certificate{{operator}}}
	w := httptest.NewRecorder()
	constructors.Plain(f.f.c).ServeHTTP(w, r)
	if w.Code != http.StatusInternalServerError || strings.Contains(w.Body.String(), "PRIVATE-TARGET-SENTINEL") || w.Body.String() != "managed session metadata unavailable\n" {
		t.Fatal("hard store failure was masked or echoed private target", w.Code)
	}
}
