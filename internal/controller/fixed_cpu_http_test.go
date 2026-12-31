package controller

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func fcpWire(t *testing.T, handler http.Handler) fcxTransport {
	t.Helper()
	dir := t.TempDir()
	_, ca, signer, caPath, _ := certificate(t, dir, "ca", nil, nil)
	pair, _, _, _, _ := certificate(t, dir, "server", ca, signer)
	_, _, _, cert, key := certificate(t, dir, "operator", ca, signer)
	_, _, _, wc, wk := certificate(t, dir, "worker:local", ca, signer)
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	server := httptest.NewUnstartedServer(handler)
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{pair}, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert}
	server.StartTLS()
	t.Cleanup(server.Close)
	operator, e := controllerclient.NewClient(server.URL, caPath, cert, key)
	if e != nil {
		t.Fatal(e)
	}
	worker, e := controllerclient.NewClient(server.URL, caPath, wc, wk)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(operator.HTTP.CloseIdleConnections)
	t.Cleanup(worker.HTTP.CloseIdleConnections)
	return fcxTransport{server, operator, worker, caPath, cert, key}
}
func fcpStatus(t *testing.T, e error, want int) {
	t.Helper()
	var failure *controllerclient.HTTPError
	if !errors.As(e, &failure) || failure.Status != want {
		t.Fatal("HTTP status", want, e)
	}
}
func ScenarioKaggleCPUPlanningHTTPApprovalSnapshotAndStrictOperatorBoundary(t *testing.T, constructors HTTPConstructors) {
	f := fcNew(t)
	fcSubmit(t, f.c, "http-plan", nil)
	ctx := context.Background()
	// Existing handlers never opt in implicitly, even when local runtime/profile
	// catalog configuration is present.
	disabled := fcpWire(t, constructors.Plain(f.c))
	fcpStatus(t, disabled.operator.Do(ctx, "POST", "/v1/finite/kaggle-cpu-plan", f.request, nil), 503)
	approval := ManagedConfig{MaxSessions: 1, WorkersPerSession: 1}
	handler := constructors.Approvals(f.c, nil, &approval)
	approval.MaxSessions = 0
	approval.WorkersPerSession = 0
	wire := fcpWire(t, handler)
	fcpStatus(t, wire.generatedWorker.Do(ctx, "POST", "/v1/finite/kaggle-cpu-plan", f.request, nil), 403)
	for _, field := range []string{"profile", "runtime_refs", "argv", "worker_id", "managed", "max_sessions"} {
		var injected map[string]any
		if e := json.Unmarshal(encoded(f.request), &injected); e != nil {
			t.Fatal(e)
		}
		injected[field] = "caller must not choose authority"
		fcpStatus(t, wire.operator.Do(ctx, "POST", "/v1/finite/kaggle-cpu-plan", injected, nil), 400)
	}
	malformed := f.request
	malformed.SchemaVersion = 2
	fcpStatus(t, wire.operator.Do(ctx, "POST", "/v1/finite/kaggle-cpu-plan", malformed, nil), 400)
	if ingressCount(t, f.c, "finite_exports") != 0 || ingressCount(t, f.c, "assignments") != 0 {
		t.Fatal("rejected request reserved work")
	}
	var envelope contracts.FiniteBundleEnvelope
	if e := wire.operator.Do(ctx, "POST", "/v1/finite/kaggle-cpu-plan", f.request, &envelope); e != nil {
		t.Fatal(e)
	}
	if e := envelope.Validate(); e != nil {
		t.Fatal(e)
	}
	identity := f.request.Identity()
	if envelope.Bundle.KaggleCPU == nil || envelope.Bundle.KaggleCPU.OwnerID != identity.OwnerID || envelope.Bundle.WorkerID != identity.WorkerID || len(envelope.Bundle.Members) != 2 {
		t.Fatal("server approval was mutable or reply not original context")
	}
	var retry contracts.FiniteBundleEnvelope
	if e := wire.operator.Do(ctx, "POST", "/v1/finite/kaggle-cpu-plan", f.request, &retry); e != nil || !bytes.Equal(encoded(retry), encoded(envelope)) {
		t.Fatal("HTTP retry renewed owner/bounds", e)
	}
	fcxNoInventory(t, f.c)
	// No-certificate transport is rejected by real TLS, before route decoding.
	client := wire.server.Client()
	request, e := http.NewRequestWithContext(ctx, "POST", wire.server.URL+"/v1/finite/kaggle-cpu-plan", bytes.NewReader(encoded(f.request)))
	if e != nil {
		t.Fatal(e)
	}
	response, e := client.Do(request)
	if e == nil {
		response.Body.Close()
		t.Fatal("TLS accepted missing client certificate")
	}
}
func ScenarioKaggleCPUPlanningActualOperatorCLITransferRetryAndDisabledRestart(t *testing.T, constructors HTTPConstructors) {
	f := fcNew(t)
	fcSubmit(t, f.c, "cli-plan", nil)
	approval := ManagedConfig{MaxSessions: 2, WorkersPerSession: 1}
	base := constructors.Approvals(f.c, nil, &approval)
	var rejectFirstBlob atomic.Bool
	rejectFirstBlob.Store(true)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && r.URL.Path == "/v1/artifacts/"+f.runtime.Executable.Digest && rejectFirstBlob.CompareAndSwap(true, false) {
			http.Error(w, "controlled transfer interruption", http.StatusServiceUnavailable)
			return
		}
		base.ServeHTTP(w, r)
	})
	wire := fcpWire(t, handler)
	binary := filepath.Join(t.TempDir(), "hermes")
	project, e := filepath.Abs("../..")
	if e != nil {
		t.Fatal(e)
	}
	build := exec.Command("go", "build", "-o", binary, "./cmd/hermes")
	build.Dir = project
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, e := build.CombinedOutput(); e != nil {
		t.Fatal(e, string(out))
	}
	input := filepath.Join(t.TempDir(), "request.json")
	finiteTestJSON(t, input, f.request)
	destination := filepath.Join(t.TempDir(), "operator-input")
	invoke := func() ([]byte, error) {
		cmd := exec.Command(binary, "--url", wire.server.URL, "--ca", wire.ca, "--cert", wire.cert, "--key", wire.key, "kaggle-cpu-plan", input, destination)
		return cmd.CombinedOutput()
	}
	if out, e := invoke(); e == nil {
		t.Fatal("controlled first GET unexpectedly succeeded", string(out))
	}
	if _, e := os.Lstat(filepath.Join(destination, "bundle.json")); !os.IsNotExist(e) {
		t.Fatal("incomplete input bundle exposed", e)
	}
	if ingressCount(t, f.c, "finite_exports") != 1 || ingressCount(t, f.c, "managed_sessions") != 1 || ingressCount(t, f.c, "assignments") != 2 {
		t.Fatal("transfer failure released/sealed another owner")
	}
	before, e := f.c.FiniteBundle(context.Background(), f.request.BundleID)
	if e != nil {
		t.Fatal(e)
	}
	out, e := invoke()
	if e != nil {
		t.Fatal(e, string(out))
	}
	var reply contracts.FiniteBundleEnvelope
	if e = contracts.Decode(bytes.NewReader(out), &reply); e != nil || !bytes.Equal(encoded(reply), encoded(before)) {
		t.Fatal("CLI transfer retry changed sealed authority", e)
	}
	var copied contracts.FiniteBundleEnvelope
	body, e := os.ReadFile(filepath.Join(destination, "bundle.json"))
	if e != nil {
		t.Fatal(e)
	}
	if e = contracts.Decode(bytes.NewReader(body), &copied); e != nil || copied.BundleDigest != before.BundleDigest {
		t.Fatal("wrong materialized bundle", e)
	}
	blob, e := os.ReadFile(filepath.Join(destination, "blobs", f.runtime.Executable.Digest))
	if e != nil || contracts.Hash(blob) != f.runtime.Executable.Digest {
		t.Fatal("unverified materialized runtime", e)
	}
	wire.server.Close()
	if e = f.c.Close(); e != nil {
		t.Fatal(e)
	}
	reopened, e := Open(f.cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close()
	again := fcpWire(t, constructors.Approvals(reopened, nil, nil))
	fcpStatus(t, again.operator.Do(context.Background(), "POST", "/v1/finite/kaggle-cpu-plan", f.request, nil), 503)
	var stored contracts.FiniteBundleEnvelope
	if e = again.operator.Do(context.Background(), "GET", "/v1/finite/bundle?id="+f.request.BundleID, nil, &stored); e != nil || !bytes.Equal(encoded(stored), encoded(before)) {
		t.Fatal("disabled restart lost old GET", e)
	}
	root := finiteTestOutput(t, before)
	finiteTestCandidate(t, root, before.Bundle.Members[0])
	ack := fcxImport(t, binary, again, root)
	if finiteRawCount(ack) != 1 {
		t.Fatal("disabled new-planning config blocked old import")
	}
	fcxStatus(t, again, before)
	fcxNoInventory(t, reopened)
}
