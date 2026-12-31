package main

import (
	"bytes"
	"context"
	"encoding/json"
	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func kaggleCLIEnvelope(t *testing.T) (contracts.KaggleCPUPlanRequest, contracts.FiniteBundleEnvelope) {
	t.Helper()
	env := finiteCLIEnvelope(t)
	base := finiteCLIRequest(env)
	request := contracts.KaggleCPUPlanRequest{SchemaVersion: 1, RequestID: base.RequestID, BundleID: base.BundleID, MemberLimit: base.MemberLimit, StopNewUnitsAt: base.StopNewUnitsAt, TerminateAt: base.TerminateAt, HandoffDeadline: base.HandoffDeadline}
	identity := request.Identity()
	b := &env.Bundle
	b.WorkerID = identity.WorkerID
	b.SessionID = identity.SessionID
	b.HostID = identity.HostID
	b.KaggleCPU = &contracts.KaggleCPUSession{OwnerID: identity.OwnerID, IssuedAt: time.Now().UTC(), Profile: contracts.KaggleCPUProfile{SchemaVersion: 1, ID: "server-approved", Revision: 1, Capacity: contracts.ResourceVector{CPUMilli: 4000, MemoryBytes: 1 << 30, SpoolBytes: 128 << 20}, GOARCH: "amd64", ISABaseline: "v1", MaxSessionSeconds: 600}}
	b.RuntimeRefs[0].GOOS = "linux"
	for _, m := range b.Members {
		m.Work.Assignment.WorkerID = b.WorkerID
		m.Work.Assignment.SessionID = b.SessionID
		m.Work.Budget.Approval.WorkerID = b.WorkerID
		m.Work.Budget.Approval.HostID = b.HostID
	}
	sealKaggleCLI(t, &env)
	return request, env
}
func sealKaggleCLI(t *testing.T, env *contracts.FiniteBundleEnvelope) {
	t.Helper()
	for i := range env.Bundle.Members {
		m := &env.Bundle.Members[i]
		m.AssignmentDigest, _ = contracts.Digest(*m.Work.Assignment)
	}
	env.BundleDigest, _ = contracts.Digest(env.Bundle)
	if e := env.Validate(); e != nil {
		t.Fatal("test reply is not independently valid", e)
	}
}
func TestKaggleCPUPlanRejectsWrongValidRepliesBeforeDestinationOrGET(t *testing.T) {
	for _, kind := range []string{"bundle", "owner", "worker", "session", "host", "member-limit", "stop", "terminate", "handoff", "nil-profile", "omitted-clocks"} {
		t.Run(kind, func(t *testing.T) {
			request, env := kaggleCLIEnvelope(t)
			b := &env.Bundle
			switch kind {
			case "bundle":
				b.BundleID = "different"
			case "owner":
				b.KaggleCPU.OwnerID = "different-owner"
			case "worker":
				b.WorkerID += "-wrong"
				for _, m := range b.Members {
					m.Work.Assignment.WorkerID = b.WorkerID
					m.Work.Budget.Approval.WorkerID = b.WorkerID
				}
			case "session":
				b.SessionID += "-wrong"
				for _, m := range b.Members {
					m.Work.Assignment.SessionID = b.SessionID
				}
			case "host":
				b.HostID += "-wrong"
				for _, m := range b.Members {
					m.Work.Budget.Approval.HostID = b.HostID
				}
			case "member-limit":
				request.MemberLimit = 1
			case "stop":
				request.StopNewUnitsAt = request.StopNewUnitsAt.Add(-time.Millisecond)
			case "terminate":
				request.TerminateAt = request.TerminateAt.Add(-time.Millisecond)
			case "handoff":
				request.HandoffDeadline = request.HandoffDeadline.Add(-time.Millisecond)
			case "nil-profile":
				b.KaggleCPU = nil
			case "omitted-clocks":
				b.KaggleCPU.Profile.MaxSessionSeconds = 0
				for _, m := range b.Members {
					m.Work.Assignment.StopNewUnitsAt = time.Time{}
					m.Work.Assignment.TerminateAt = time.Time{}
					m.Work.Assignment.HandoffDeadline = time.Time{}
				}
			}
			sealKaggleCLI(t, &env)
			if e := request.Validate(); e != nil {
				t.Fatal(e)
			}
			posts, gets := 0, 0
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.URL.Path != "/v1/finite/kaggle-cpu-plan" {
					gets++
					http.Error(w, "no payload access allowed", 500)
					return
				}
				posts++
				json.NewEncoder(w).Encode(env)
			}))
			defer server.Close()
			dir := t.TempDir()
			file := filepath.Join(dir, "request.json")
			finiteCLIJSON(t, file, request)
			destination := filepath.Join(dir, "uncreated")
			var output bytes.Buffer
			handled, e := runFiniteCommand(context.Background(), &controllerclient.Client{URL: server.URL, HTTP: server.Client()}, []string{"kaggle-cpu-plan", file, destination}, &output)
			if !handled || e == nil || posts != 1 || gets != 0 || output.Len() != 0 {
				t.Fatal("wrong reply crossed planning boundary", e, posts, gets, output.String())
			}
			if _, e = os.Lstat(destination); !os.IsNotExist(e) {
				t.Fatal("invalid planning reply created destination", e)
			}
		})
	}
}
func TestKaggleCPUPlanStrictRequestBeforeTransport(t *testing.T) {
	request, _ := kaggleCLIEnvelope(t)
	body, _ := json.Marshal(request)
	for _, field := range []string{"profile", "runtime", "argv", "worker_id", "host_id", "session_id", "managed_limits", "max_sessions", "policy", "workers_per_session"} {
		t.Run(field, func(t *testing.T) {
			dir := t.TempDir()
			file := filepath.Join(dir, "request.json")
			invalid := append([]byte{}, body[:len(body)-1]...)
			invalid = append(invalid, []byte(`,"`+field+`":{}}`)...)
			if e := os.WriteFile(file, invalid, 0600); e != nil {
				t.Fatal(e)
			}
			destination := filepath.Join(dir, "none")
			handled, e := runFiniteCommand(context.Background(), nil, []string{"kaggle-cpu-plan", file, destination}, io.Discard)
			if !handled || e == nil {
				t.Fatal("server approval/identity choice passed request decoder", field, e)
			}
			if _, e = os.Lstat(destination); !os.IsNotExist(e) {
				t.Fatal("invalid request touched destination")
			}
		})
	}
	dir := t.TempDir()
	fifo := filepath.Join(dir, "fifo")
	if e := unix.Mkfifo(fifo, 0600); e != nil {
		t.Fatal(e)
	}
	regular := filepath.Join(dir, "valid.json")
	finiteCLIJSON(t, regular, request)
	link := filepath.Join(dir, "request-link")
	if e := os.Symlink(regular, link); e != nil {
		t.Fatal(e)
	}
	for _, path := range []string{fifo, dir, link} {
		if handled, e := runFiniteCommand(context.Background(), nil, []string{"kaggle-cpu-plan", path, filepath.Join(dir, "none")}, io.Discard); !handled || e == nil {
			t.Fatal("nonregular planning request accepted", path, e)
		}
	}
	if handled, e := runFiniteCommand(context.Background(), nil, []string{"kaggle-cpu-plan"}, io.Discard); !handled || e == nil {
		t.Fatal("invalid command arity accepted")
	}
}
func TestKaggleCPUPlanTransferRetryRetainsSameSealedAuthority(t *testing.T) {
	request, env := kaggleCLIEnvelope(t)
	first, second := []byte("approved runtime bytes"), []byte("approved support bytes")
	a := contracts.Artifact{Digest: contracts.Hash(first), Size: int64(len(first)), MediaType: "application/octet-stream"}
	b := contracts.Artifact{Digest: contracts.Hash(second), Size: int64(len(second)), MediaType: "application/octet-stream"}
	env.Bundle.RuntimeRefs[0].Executable = a
	env.Bundle.RuntimeRefs[0].Support = []contracts.Artifact{b}
	env.Bundle.Blobs = []contracts.Artifact{a, b}
	sealKaggleCLI(t, &env)
	fail := true
	posts := 0
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && r.URL.Path == "/v1/finite/kaggle-cpu-plan" {
			var actual contracts.KaggleCPUPlanRequest
			if e := contracts.Decode(r.Body, &actual); e != nil {
				t.Error(e)
				http.Error(w, "bad", 400)
				return
			}
			want, _ := contracts.Digest(request)
			got, _ := contracts.Digest(actual)
			if got != want {
				t.Error("retry changed original request authority")
			}
			posts++
			json.NewEncoder(w).Encode(env)
			return
		}
		switch r.URL.Path {
		case "/v1/artifacts/" + a.Digest:
			w.Write(first)
		case "/v1/artifacts/" + b.Digest:
			if fail {
				http.Error(w, "retry later", 429)
				return
			}
			w.Write(second)
		default:
			t.Error("unexpected transport", r.Method, r.URL.Path)
			http.Error(w, "unexpected", 500)
		}
	}))
	defer server.Close()
	dir := t.TempDir()
	file := filepath.Join(dir, "request.json")
	finiteCLIJSON(t, file, request)
	destination := filepath.Join(dir, "operator-input")
	client := &controllerclient.Client{URL: server.URL, HTTP: server.Client()}
	args := []string{"kaggle-cpu-plan", file, destination}
	var output bytes.Buffer
	handled, e := runFiniteCommand(context.Background(), client, args, &output)
	if !handled || e == nil || !strings.Contains(e.Error(), "SAME planning request") {
		t.Fatal("partial transfer lost original reserved authority", e)
	}
	if _, e = os.Stat(filepath.Join(destination, "bundle.json")); !os.IsNotExist(e) {
		t.Fatal("manifest exposed before complete blob transfer")
	}
	retained, e := os.ReadFile(filepath.Join(destination, "blobs", a.Digest))
	if e != nil || !bytes.Equal(retained, first) {
		t.Fatal("earlier complete blob discarded", e)
	}
	fail = false
	handled, e = runFiniteCommand(context.Background(), client, args, &output)
	if !handled || e != nil {
		t.Fatal(e)
	}
	var saved contracts.FiniteBundleEnvelope
	root, e := os.OpenRoot(destination)
	if e != nil {
		t.Fatal(e)
	}
	e = finiteCLIMetadata(root, "bundle.json", &saved)
	root.Close()
	if e != nil || saved.BundleDigest != env.BundleDigest {
		t.Fatal("retry resealed or changed bundle", e)
	}
	if _, e = runFiniteCommand(context.Background(), client, args, io.Discard); e != nil || posts != 3 {
		t.Fatal("same planning request replay failed", e, posts)
	}
}
