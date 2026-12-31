package controllerhttp

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/controller"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// managedRoute exposes only existing public owner metadata, after mTLS auth.
// In particular it never loads the separate capability-bearing input_stage.
func (s *server) managedRoute(w http.ResponseWriter, r *http.Request, operator bool) bool {
	const prefix = "/v1/managed-sessions"
	if r.URL.Path != prefix && !strings.HasPrefix(r.URL.Path, prefix+"/") {
		return false
	}
	if !operator {
		http.Error(w, "operator required", http.StatusForbidden)
		return true
	}
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return true
	}
	id := strings.TrimPrefix(r.URL.Path, prefix+"/")
	view := ""
	if strings.HasSuffix(id, "/terminal-status") {
		view = "terminal"
		id = strings.TrimSuffix(id, "/terminal-status")
	} else if strings.HasSuffix(id, "/failure-status") {
		view = "failure"
		id = strings.TrimSuffix(id, "/failure-status")
	} else if strings.HasSuffix(id, "/memory-status") {
		view = "memory"
		id = strings.TrimSuffix(id, "/memory-status")
	}
	if r.URL.Path == prefix || id == "" || len(id) > 256 || strings.ContainsAny(id, "/\x00\r\n") {
		http.Error(w, "managed session ID required as one bounded path segment", http.StatusBadRequest)
		return true
	}
	var result any
	var err error
	switch view {
	case "terminal":
		result, err = s.controller.ManagedTerminalStatus(r.Context(), id)
	case "failure":
		result, err = s.controller.ManagedFailureStatus(r.Context(), id)
	case "memory":
		result, err = s.controller.ManagedMemoryStatus(r.Context(), id)
	default:
		result, err = s.controller.ManagedSession(r.Context(), id)
	}
	if err != nil {
		var memory *controller.ManagedMemoryStatusError
		if errors.As(err, &memory) && memory.Stage == controller.ManagedMemoryProjection {
			// Preserve the pre-error header-setting order; http.Error supplies the
			// error content type. A missing projection dependency is not a missing owner.
			w.Header().Set("Content-Type", "application/json")
			log.Print("managed memory metadata read failed")
			http.Error(w, "managed memory metadata unavailable", http.StatusInternalServerError)
		} else if errors.Is(err, sql.ErrNoRows) {
			http.Error(w, "managed session not found", http.StatusNotFound)
		} else {
			// Do not echo request targets or private metadata through store errors.
			log.Print("managed session metadata read failed")
			http.Error(w, "managed session metadata unavailable", http.StatusInternalServerError)
		}
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
	return true
}

func (s *server) serve(w http.ResponseWriter, r *http.Request) {
	s.serveHTTP(w, r, false, nil, nil)
}
func (s *server) serveHTTP(w http.ResponseWriter, r *http.Request, workflows bool, approval *controller.WorkflowAdapterConfig, cpuPlanning *controller.ManagedConfig, logSources ...controller.ManagedLogSource) {
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.PeerCertificates) == 0 {
		http.Error(w, "client certificate required", 401)
		return
	}
	principal := r.TLS.PeerCertificates[0].Subject.CommonName
	operator := principal == "operator"
	workerID := strings.TrimPrefix(principal, "worker:")
	worker := strings.HasPrefix(principal, "worker:") && s.controller.WorkerAllowed(workerID)
	if !operator && !worker {
		http.Error(w, "unknown principal", 403)
		return
	}
	if len(logSources) > 1 {
		panic("one managed log source required")
	}
	var logSource controller.ManagedLogSource
	if len(logSources) == 1 {
		logSource = logSources[0]
	}
	if s.workerBudgetRoute(w, r, workerID, worker) {
		return
	}
	if s.jobLogsRoute(w, r, workerID, worker) {
		return
	}
	if s.managedLogsRoute(w, r, operator, logSource) {
		return
	}
	if s.managedOutputArchiveRoute(w, r, operator, logSource) {
		return
	}
	if workflows && s.serveWorkflowHTTP(w, r, principal, approval) {
		return
	}
	fail := func(e error) { http.Error(w, e.Error(), 400) }
	w.Header().Set("Content-Type", "application/json")
	if s.finiteRoute(w, r, operator, cpuPlanning) {
		return
	}
	if s.preparationRoute(w, r, operator) {
		return
	}
	if s.managedRoute(w, r, operator) {
		return
	}
	if s.unitOpsHTTP(w, r, operator) {
		return
	}
	if strings.HasPrefix(r.URL.Path, "/v1/artifacts/") {
		digest := strings.TrimPrefix(r.URL.Path, "/v1/artifacts/")
		if len(digest) != 64 {
			fail(errors.New("invalid digest"))
			return
		}
		if worker {
			if e := s.controller.CheckArtifactAssignment(workerID, r.URL.Query().Get("assignment")); e != nil {
				http.Error(w, "assignment required", 403)
				return
			}
		}
		if r.Method == "PUT" {
			size, e := strconv.ParseInt(r.Header.Get("X-Artifact-Size"), 10, 64)
			if e != nil {
				fail(e)
				return
			}
			assignment := ""
			if worker {
				assignment = r.URL.Query().Get("assignment")
			}
			if e = s.controller.PublishArtifact(r.Context(), digest, size, assignment, r.Body); e != nil {
				status := http.StatusInternalServerError
				if errors.Is(e, controller.ErrControllerCapacity) {
					status = http.StatusServiceUnavailable
				} else if errors.Is(e, controller.ErrInvalidArtifact) {
					status = http.StatusBadRequest
				}
				http.Error(w, e.Error(), status)
				return
			}
			json.NewEncoder(w).Encode(contracts.Acknowledgment{SchemaVersion: 1, Published: true})
			return
		}
		if r.Method == "GET" && (operator || worker) {
			assignment := ""
			if worker {
				assignment = r.URL.Query().Get("assignment")
			}
			download, e := s.controller.OpenArtifactDownload(r.Context(), digest, assignment)
			if e != nil {
				status := http.StatusBadRequest
				var access *controller.ArtifactAccessError
				if errors.As(e, &access) {
					switch access.Stage {
					case controller.ArtifactAssignmentAccess, controller.ArtifactDownloadScope:
						status = http.StatusForbidden
					case controller.ArtifactDownloadAdmission:
						status = http.StatusInternalServerError
						if errors.Is(e, controller.ErrControllerCapacity) {
							status = http.StatusServiceUnavailable
						}
					}
				}
				http.Error(w, e.Error(), status)
				return
			}
			defer download.Release()
			stopIO := context.AfterFunc(download.Context, func() {
				if e := http.NewResponseController(w).SetWriteDeadline(time.Now()); e != nil && !errors.Is(e, http.ErrNotSupported) {
					log.Printf("cancel artifact response: %v", e)
				}
			})
			defer stopIO()
			defer download.Content.Close()
			http.ServeContent(w, r.WithContext(download.Context), download.Name, download.ModTime, download.Content)
			return
		}
		http.Error(w, "forbidden", 403)
		return
	}
	if r.Method == "GET" && r.URL.Path == "/v1/resources" && operator {
		status, e := s.controller.ResourceStatus(r.Context(), r.URL.Query().Get("host"))
		if e != nil {
			fail(e)
			return
		}
		json.NewEncoder(w).Encode(status)
		return
	}
	if r.Method == "GET" && r.URL.Path == "/v1/status" && operator {
		status, e := s.controller.Status(r.Context(), r.URL.Query().Get("run"))
		if e != nil {
			fail(e)
			return
		}
		json.NewEncoder(w).Encode(status)
		return
	}
	if r.Method == "GET" && r.URL.Path == "/v1/control/status" && operator {
		status, e := s.controller.ControlStatus(r.Context(), r.URL.Query().Get("kind"), r.URL.Query().Get("target"))
		if e != nil {
			fail(e)
			return
		}
		json.NewEncoder(w).Encode(status)
		return
	}
	if r.Method != "POST" {
		http.Error(w, "not found", 404)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, contracts.MaxMetadataBytes)
	if worker {
		b, e := io.ReadAll(r.Body)
		if e != nil {
			fail(e)
			return
		}
		var identity struct {
			WorkerID string `json:"worker_id"`
		}
		if e = json.Unmarshal(b, &identity); e != nil {
			fail(e)
			return
		}
		if identity.WorkerID != workerID {
			http.Error(w, "worker certificate/body mismatch", 403)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(b))
	}
	if s.controlRoute(w, r, operator, worker) {
		return
	}
	var result []byte
	var e error
	switch r.URL.Path {
	case "/v1/runs":
		if !operator {
			http.Error(w, "operator required", 403)
			return
		}
		var submission contracts.Submission
		if e = contracts.Decode(r.Body, &submission); e == nil {
			result, e = s.controller.Submit(r.Context(), submission)
		}
	case "/v1/resource-policy":
		if !operator {
			http.Error(w, "operator required", 403)
			return
		}
		var policy contracts.PolicyRequest
		if e = contracts.Decode(r.Body, &policy); e == nil {
			var acknowledgment contracts.Acknowledgment
			acknowledgment, e = s.controller.UpdateResourcePolicy(r.Context(), policy)
			if e == nil {
				result, e = json.Marshal(acknowledgment)
			}
		}
	case "/v1/resource-stop":
		if !worker {
			http.Error(w, "worker required", 403)
			return
		}
		var stop contracts.ResourceStop
		if e = contracts.Decode(r.Body, &stop); e == nil {
			result, e = s.controller.ReportResourceStop(r.Context(), stop)
		}
	case "/v1/register":
		if !worker {
			http.Error(w, "worker required", 403)
			return
		}
		var registration contracts.WorkerRegistration
		if e = contracts.Decode(r.Body, &registration); e == nil {
			result, e = s.controller.RegisterWorker(r.Context(), registration)
		}
	case "/v1/poll":
		if !worker {
			http.Error(w, "worker required", 403)
			return
		}
		var p contracts.PollRequest
		if e = contracts.Decode(r.Body, &p); e == nil {
			if p.WorkerID != workerID {
				fail(errors.New("worker mismatch"))
				return
			}
			result, e = s.controller.Poll(r.Context(), p)
		}
	case "/v1/receipt":
		if !worker {
			http.Error(w, "worker required", 403)
			return
		}
		var p contracts.Receipt
		if e = contracts.Decode(r.Body, &p); e == nil {
			result, e = s.controller.Receive(r.Context(), p)
		}
	case "/v1/candidate":
		if !worker {
			http.Error(w, "worker required", 403)
			return
		}
		var p contracts.CandidateReport
		if e = contracts.Decode(r.Body, &p); e == nil {
			result, e = s.controller.ReportCandidate(r.Context(), p)
		}
	case "/v1/final":
		if !worker {
			http.Error(w, "worker required", 403)
			return
		}
		var p contracts.FinalReport
		if e = contracts.Decode(r.Body, &p); e == nil {
			result, e = s.controller.ReportFinal(r.Context(), p)
		}
	default:
		http.Error(w, "not found", 404)
		return
	}
	if e != nil {
		fail(e)
		return
	}
	w.Write(result)
}
