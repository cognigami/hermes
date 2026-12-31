package controller

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"hermes/internal/controllerclient"
)

// This fixture provisions no worker registration or observed Linux machine.
// TLS authenticates an operator and also a deliberately unauthorized generated
// worker identity; the runtime artifact remains inert catalog test data.
type fcxTransport struct {
	server                    *httptest.Server
	operator, generatedWorker *controllerclient.Client
	ca, cert, key             string
}

func fcxWire(t *testing.T, constructors HTTPConstructors, c *Controller, worker string) fcxTransport {
	t.Helper()
	dir := t.TempDir()
	_, ca, signer, caPath, _ := certificate(t, dir, "ca", nil, nil)
	serverPair, _, _, _, _ := certificate(t, dir, "server", ca, signer)
	_, _, _, cert, key := certificate(t, dir, "operator", ca, signer)
	_, _, _, workerCert, workerKey := certificate(t, dir, "worker:"+worker, ca, signer)
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	server := httptest.NewUnstartedServer(constructors.Plain(c))
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverPair}, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert}
	server.StartTLS()
	t.Cleanup(server.Close)
	operator, err := controllerclient.NewClient(server.URL, caPath, cert, key)
	if err != nil {
		t.Fatal(err)
	}
	generated, err := controllerclient.NewClient(server.URL, caPath, workerCert, workerKey)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(operator.HTTP.CloseIdleConnections)
	t.Cleanup(generated.HTTP.CloseIdleConnections)
	return fcxTransport{server, operator, generated, caPath, cert, key}
}
func fcxImport(t *testing.T, binary string, wire fcxTransport, root string) contracts.FiniteImportAck {
	t.Helper()
	cmd := exec.Command(binary, "--url", wire.server.URL, "--ca", wire.ca, "--cert", wire.cert, "--key", wire.key, "finite-import", root)
	var out, diagnostic bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &diagnostic
	if err := cmd.Run(); err != nil {
		t.Fatalf("fixed-profile operator CLI: %v %s %s", err, diagnostic.String(), out.String())
	}
	var ack contracts.FiniteImportAck
	if err := contracts.Decode(&out, &ack); err != nil {
		t.Fatal(err)
	}
	if err := ack.Validate(); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(filepath.Join(root, "ack.json"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var saved contracts.FiniteImportAck
	if err = contracts.Decode(f, &saved); err != nil || !bytes.Equal(encoded(ack), encoded(saved)) {
		t.Fatalf("CLI did not retain genuine current ACK: %+v %+v %v", ack, saved, err)
	}
	return ack
}
func fcxCandidate(t *testing.T, root string, member contracts.FiniteMember, fill byte) (contracts.CandidateReport, contracts.Artifact, []byte) {
	t.Helper()
	report, old := finiteTestCandidate(t, root, member)
	if err := os.Remove(filepath.Join(root, "candidates", old+".json")); err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{fill}, 256<<10)
	ref := contracts.Artifact{Digest: contracts.Hash(data), Size: int64(len(data)), MediaType: "application/octet-stream"}
	report.Candidate.Files[0].Artifact = ref
	digest, _ := contracts.Digest(report.Candidate)
	finiteTestJSON(t, filepath.Join(root, "candidates", digest+".json"), report)
	if err := os.WriteFile(filepath.Join(root, "blobs", ref.Digest), data, 0600); err != nil {
		t.Fatal(err)
	}
	return report, ref, data
}
func fcxStatus(t *testing.T, wire fcxTransport, env contracts.FiniteBundleEnvelope) ResourceHostStatus {
	t.Helper()
	var status ResourceHostStatus
	if err := wire.operator.Do(context.Background(), "GET", "/v1/resources?host="+env.Bundle.HostID, nil, &status); err != nil {
		t.Fatal(err)
	}
	issued := env.Bundle.Members[0].Work.Budget
	if status.SchemaVersion != 1 || status.Observed != nil || status.KaggleCPU == nil || !status.CapacityKnown || status.PolicyRevision != issued.PolicyRevision || !bytes.Equal(encoded(status.Approval), encoded(issued.Approval)) || !bytes.Equal(encoded(status.KaggleCPU), encoded(env.Bundle.KaggleCPU)) || status.EffectiveLimit != issued.Approval.Limits {
		t.Fatalf("HTTP status substituted observed/current-template authority: %+v", status)
	}
	return status
}
func fcxNoInventory(t *testing.T, c *Controller) {
	t.Helper()
	for _, table := range []string{"host_observations", "worker_spool_accounts"} {
		if ingressCount(t, c, table) != 0 {
			t.Fatalf("fixed profile created %s", table)
		}
	}
}
func fcxReceived(t *testing.T, c *Controller, assignment string, want int64) {
	t.Helper()
	var received int64
	if err := c.db.QueryRow(`SELECT bytes FROM assignment_output WHERE assignment_id=?`, assignment).Scan(&received); err != nil || received != want {
		t.Fatalf("original member %s received=%d want=%d err=%v", assignment, received, want, err)
	}
}
func fcxPolicy(t *testing.T, wire fcxTransport, policy contracts.ResourcePolicy) {
	t.Helper()
	r := contracts.PolicyRequest{SchemaVersion: 1, RequestID: fmt.Sprintf("fcx-policy-%d", policy.Revision), ExpectedRevision: policy.Revision - 1, Policy: policy}
	if err := wire.operator.Do(context.Background(), "POST", "/v1/resource-policy", r, nil); err != nil {
		t.Fatal(err)
	}
}
func ScenarioFixedCPUOperatorTransportOriginalRightsAndUnstartedEvidence(t *testing.T, constructors HTTPConstructors) {
	binary := filepath.Join(t.TempDir(), "hermes")
	build := exec.Command("go", "build", "-o", binary, "./cmd/hermes")
	build.Dir = "../.."
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatal(err, string(out))
	}
	t.Run("issued-member-ingress-template-update-replay-and-unconfigured-restart", func(t *testing.T) {
		f := fcNew(t)
		fcSubmit(t, f.c, "fcx-raw", nil)
		owner, env := fcPlan(t, f)
		wire := fcxWire(t, constructors, f.c, env.Bundle.WorkerID)
		root := finiteTestOutput(t, env)
		if env.Bundle.KaggleCPU == nil || owner.ProviderKind == kaggle.FakeNativeDarwin {
			t.Fatal("planned Linux profile became fake dispatch")
		}
		fcxNoInventory(t, f.c)
		before := fcxStatus(t, wire, env)
		if before.KaggleCPU.Profile.Capacity.CPUMilli != 4000 || before.EffectiveLimit.CPUMilli != 800 {
			t.Fatal("provisioned capacity conflated with approval")
		}
		var response contracts.Work
		err := wire.generatedWorker.Do(context.Background(), "POST", "/v1/poll", contracts.PollRequest{SchemaVersion: 1, RequestID: "not-online", WorkerID: env.Bundle.WorkerID, SessionID: env.Bundle.SessionID}, &response)
		var denied *controllerclient.HTTPError
		if !errors.As(err, &denied) || denied.Status != http.StatusForbidden {
			t.Fatalf("generated planned worker authenticated online: %v", err)
		}
		tx, err := f.c.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		policy, err := f.c.policy(tx)
		if err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
		host, _ := approvalForHost(policy, policy.ControllerHostID)
		used, _, err := f.c.hostUsage(tx, policy, host, -1)
		if err == nil {
			err = f.c.addOutputReservations(tx, &used)
		}
		tx.Rollback()
		if err != nil {
			t.Fatal(err)
		}
		next := copyFixturePolicy(t, &policy)
		next.Revision++
		for i := range next.Hosts {
			h := &next.Hosts[i]
			if h.HostID == policy.ControllerHostID {
				h.Limits.SpoolBytes = used.SpoolBytes + (64 << 10)
			}
			if h.HostID == "cpu-budget" {
				h.Limits.CPUMilli = 200
				h.Limits.MemoryBytes = 256 << 20
				h.Limits.SpoolBytes = 32 << 20
			}
		}
		fcxPolicy(t, wire, next)
		fcxStatus(t, wire, env)
		first, artifact, data := fcxCandidate(t, root, env.Bundle.Members[0], 'a')
		if err = wire.operator.Publish(context.Background(), artifact.Digest, artifact.Size, first.AssignmentID, bytes.NewReader(data)); err == nil {
			t.Fatal("generic operator query borrowed planned output credit")
		}
		ack := fcxImport(t, binary, wire, root)
		if finiteRawCount(ack) != 1 {
			t.Fatal("first bound raw ACK", ack)
		}
		fcxReceived(t, f.c, first.AssignmentID, artifact.Size)
		next.Revision++
		for i := range next.Hosts {
			if next.Hosts[i].HostID == policy.ControllerHostID {
				next.Hosts[i].Limits.SpoolBytes = host.Limits.SpoolBytes
			}
		}
		next.TransferReservation.SpoolBytes = 128 << 10
		fcxPolicy(t, wire, next)
		second, secondArtifact, secondData := fcxCandidate(t, root, env.Bundle.Members[1], 'b')
		if err = wire.operator.Publish(context.Background(), secondArtifact.Digest, secondArtifact.Size, second.AssignmentID, bytes.NewReader(secondData)); err == nil {
			t.Fatal("generic query borrowed issued transfer minimum")
		}
		ack = fcxImport(t, binary, wire, root)
		if finiteRawCount(ack) != 2 {
			t.Fatal("planned issued transport failed", ack)
		}
		fcxReceived(t, f.c, first.AssignmentID, artifact.Size)
		fcxReceived(t, f.c, second.AssignmentID, secondArtifact.Size)
		if ingressCount(t, f.c, "assignment_output_blobs") != 2 {
			t.Fatal("repeated raw import duplicated/lost source links")
		}
		fcxStatus(t, wire, env)
		fcxNoInventory(t, f.c)
		newer := f.profile
		newer.Revision++
		if err = f.c.ConfigureKaggleCPUPlanning(context.Background(), newer, "cpu-budget", nil); err != nil {
			t.Fatal(err)
		}
		wire.server.Close()
		if err = f.c.Close(); err != nil {
			t.Fatal(err)
		}
		cfg := f.cfg
		cfg.ResourcePolicy = &next
		reopened, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		wire = fcxWire(t, constructors, reopened, env.Bundle.WorkerID)
		stored, err := reopened.FiniteBundle(context.Background(), owner.BundleID)
		if err != nil || !bytes.Equal(encoded(stored), encoded(env)) {
			t.Fatalf("restart changed original planned bounds/authority: %v", err)
		}
		fresh := f.request
		fresh.RequestID = "fcx-fresh-unconfigured"
		fresh.BundleID = "fcx-fresh-unconfigured"
		if _, err = reopened.CreateKaggleCPUSession(context.Background(), ManagedConfig{MaxSessions: 4, WorkersPerSession: 1}, fresh); err == nil {
			t.Fatal("runtime-disabled restart restored planning approval")
		}
		current := fcxImport(t, binary, wire, root)
		if !bytes.Equal(encoded(current), encoded(ack)) {
			t.Fatalf("repeated old import changed genuine ACK: %+v %+v", ack, current)
		}
		fcxStatus(t, wire, env)
		fcxReceived(t, reopened, first.AssignmentID, artifact.Size)
		fcxReceived(t, reopened, second.AssignmentID, secondArtifact.Size)
		fcxNoInventory(t, reopened)
		if ingressCount(t, reopened, "acceptances") != 0 || ingressCount(t, reopened, "execution_reports") != 0 {
			t.Fatal("supplied raw transport fabricated science or lifecycle")
		}
	})
	t.Run("candidate-and-never-started-final-via-existing-cli", func(t *testing.T) {
		f := fcNew(t)
		fcSubmit(t, f.c, "fcx-lifecycle", nil)
		_, env := fcPlan(t, f)
		wire := fcxWire(t, constructors, f.c, env.Bundle.WorkerID)
		root := finiteTestOutput(t, env)
		finiteTestCandidate(t, root, env.Bundle.Members[0])
		stopped := finiteNoStart(env, env.Bundle.Members[1])
		finiteTestJSON(t, filepath.Join(root, "finals", stopped.AssignmentDigest+".json"), stopped)
		ack := fcxImport(t, binary, wire, root)
		if finiteRawCount(ack) != 1 || len(ack.Members) != 2 {
			t.Fatal("usable raw sibling was not retained", ack)
		}
		finalAcknowledged := false
		for _, member := range ack.Members {
			if member.AssignmentDigest == stopped.AssignmentDigest && member.FinalDigest != "" {
				finalAcknowledged = true
			}
		}
		if !finalAcknowledged {
			t.Fatal("never-started final not genuinely acknowledged")
		}
		var live int
		if err := f.c.db.QueryRow(`SELECT count(*) FROM allocation_reservations r JOIN assignments a ON a.id=r.assignment_id WHERE a.final IS NULL AND NOT EXISTS(SELECT 1 FROM terminal_evidence t WHERE t.assignment_id=a.id)`).Scan(&live); err != nil {
			t.Fatal(err)
		}
		var retained contracts.ResourceVector
		if err := f.c.db.QueryRow(`SELECT cpu,memory,spool FROM allocation_reservations WHERE assignment_id=?`, stopped.Reconciliation.AssignmentID).Scan(&retained.CPUMilli, &retained.MemoryBytes, &retained.SpoolBytes); err != nil || retained != env.Bundle.Members[1].Work.Assignment.Allocation.Resources {
			t.Fatalf("original terminal allocation history changed: %+v %v", retained, err)
		}
		owners, physical, accepted := ingressCount(t, f.c, "owners"), ingressCount(t, f.c, "allocation_reservations"), ingressCount(t, f.c, "acceptances")
		if owners != 1 || live != 1 || physical != 2 || accepted != 0 {
			t.Fatalf("wrong live release/history/acceptance: owners=%d live=%d retained=%d accepted=%d", owners, live, physical, accepted)
		}
		again := fcxImport(t, binary, wire, root)
		if !bytes.Equal(encoded(ack), encoded(again)) {
			t.Fatal("final/raw ACK replay changed")
		}
		fcxNoInventory(t, f.c)
		fcxStatus(t, wire, env)
	})
}
