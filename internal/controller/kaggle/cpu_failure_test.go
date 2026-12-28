package kaggle

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"hermes/internal/contracts"
)

func TestCPUNotebookFailureReasonExactBoundedClassification(t *testing.T) {
	const memory = "Your notebook tried to allocate more memory than is available."
	const secret = "https://synthetic.invalid/PRIVATE-CAPABILITY?token=PRIVATE-TOKEN"
	for _, tc := range []struct {
		name, message string
		want          NotebookFailureReason
	}{
		{"exact-memory", memory, NotebookFailureReportedMemory},
		{"trimmed-memory", " \t\r\n" + memory + "\n ", NotebookFailureReportedMemory},
		{"at-byte-bound", memory + strings.Repeat(" ", 4096-len(memory)), NotebookFailureReportedMemory},
		{"empty", "", NotebookFailureUnspecified},
		{"whitespace", " \r\n\t", NotebookFailureUnspecified},
		{"unknown", "Synthetic unrelated notebook diagnostic", NotebookFailureUnspecified},
		{"case-change", strings.ToLower(memory), NotebookFailureUnspecified},
		{"missing-period", strings.TrimSuffix(memory, "."), NotebookFailureUnspecified},
		{"secret-url", secret, NotebookFailureUnspecified},
		{"memory-plus-secret", memory + " " + secret, NotebookFailureUnspecified},
		{"overlong", strings.Repeat("x", 4097), NotebookFailureUnspecified},
		{"overlong-trimmable", memory + strings.Repeat(" ", 4097-len(memory)), NotebookFailureUnspecified},
		{"control", memory + "\x00", NotebookFailureUnspecified},
		{"terminal-control", "\x1b[31m" + memory, NotebookFailureUnspecified},
		{"multibyte", memory + "\u00e9", NotebookFailureUnspecified},
		{"multibyte-byte-bound", strings.Repeat("\u2003", 1366) + memory, NotebookFailureUnspecified},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := cpuNotebookFailureReason(tc.message)
			if got != tc.want || !got.Valid() {
				t.Fatal("incorrect bounded allowlisted classification")
			}
			if strings.Contains(got.Summary(), "PRIVATE") || strings.Contains(string(got), "PRIVATE") {
				t.Fatal("classification exposed synthetic provider content")
			}
		})
	}
}

func TestNotebookFailureReasonStaticSummaryAndValidation(t *testing.T) {
	const fallback = "Provider reported a notebook error; no allowlisted reason is available."
	const memory = "Provider reported notebook-level memory exhaustion; this is not a measured per-member OOM or required allocation."
	for _, tc := range []struct {
		reason NotebookFailureReason
		valid  bool
		text   string
	}{
		{NotebookFailureUnspecified, true, fallback},
		{NotebookFailureReportedMemory, true, memory},
		{"", false, fallback},
		{"https://synthetic.invalid/PRIVATE-CAPABILITY?token=PRIVATE-TOKEN", false, fallback},
		{"arbitrary\x1b[31m\nprovider text", false, fallback},
	} {
		if tc.reason.Valid() != tc.valid || tc.reason.Summary() != tc.text {
			t.Fatal("reason validity or static summary contract changed")
		}
	}
	ref := Ref{Owner: "owner", Slug: "execution", Version: 7, Private: true}
	for _, tc := range []struct {
		name     string
		terminal bool
		status   TerminalStatus
		reason   NotebookFailureReason
		valid    bool
	}{
		{"legacy", true, "", "", true},
		{"legacy-error", true, TerminalError, "", true},
		{"nonterminal-legacy", false, "", "", true},
		{"memory", true, TerminalError, NotebookFailureReportedMemory, true},
		{"unspecified", true, TerminalError, NotebookFailureUnspecified, true},
		{"nonterminal-reason", false, "", NotebookFailureReportedMemory, false},
		{"kindless-reason", true, "", NotebookFailureReportedMemory, false},
		{"complete-reason", true, TerminalComplete, NotebookFailureReportedMemory, false},
		{"cancel-reason", true, TerminalCancelAcknowledged, NotebookFailureUnspecified, false},
		{"arbitrary-reason", true, TerminalError, "PRIVATE-CAPABILITY", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observation := Observation{Execution: ref, SubmissionKey: "original-key", BundleDigest: contracts.Hash([]byte("original-bundle")), Terminal: tc.terminal, TerminalStatus: tc.status, FailureReason: tc.reason}
			err := observation.Validate(ref, observation.SubmissionKey, observation.BundleDigest)
			if (err == nil) != tc.valid {
				t.Fatal("incorrect observation failure-reason qualification")
			}
			if err != nil && strings.Contains(err.Error(), "PRIVATE") {
				t.Fatal("validation echoed an arbitrary failure reason")
			}
		})
	}
}

func TestCPUNotebookFailureReasonRequiresExactCorrelatedError(t *testing.T) {
	const memory = "Your notebook tried to allocate more memory than is available."
	const secret = "https://synthetic.invalid/PRIVATE-CAPABILITY?token=PRIVATE-TOKEN"
	for _, tc := range []struct {
		name, status, message, changed string
		known                          bool
		want                           NotebookFailureReason
	}{
		{"error-memory", "ERROR", memory, "", true, NotebookFailureReportedMemory},
		{"error-unknown", "ERROR", "Synthetic unrecognized diagnostic", "", true, NotebookFailureUnspecified},
		{"error-empty", "ERROR", "", "", true, NotebookFailureUnspecified},
		{"error-secret", "ERROR", secret, "", true, NotebookFailureUnspecified},
		{"error-oversize", "ERROR", strings.Repeat("x", 4097), "", true, NotebookFailureUnspecified},
		{"error-control", "ERROR", memory + "\x00", "", true, NotebookFailureUnspecified},
		{"error-multibyte", "ERROR", memory + "\u00e9", "", true, NotebookFailureUnspecified},
		{"complete", "COMPLETE", memory, "", true, ""},
		{"cancel", "CANCEL_ACKNOWLEDGED", memory, "", true, ""},
		{"cancel-requested", "CANCEL_REQUESTED", memory, "", true, ""},
		{"running", "RUNNING", memory, "", true, ""},
		{"lowercase", "error", memory, "", true, ""},
		{"status-refused", "ERROR", secret, "status-refused", true, ""},
		{"unbound", "ERROR", memory, "", false, ""},
		{"different-known-version", "ERROR", memory, "known-version", true, ""},
		{"wrong-source", "ERROR", memory, "source", true, ""},
		{"wrong-input", "ERROR", memory, "input", true, ""},
		{"wrong-version", "ERROR", memory, "version", true, ""},
		{"wrong-privacy", "ERROR", memory, "privacy", true, ""},
		{"wrong-cpu", "ERROR", memory, "gpu", true, ""},
		{"wrong-internet", "ERROR", memory, "internet", true, ""},
		{"correlation-refused", "ERROR", secret, "refused", true, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			intent, input, source := cpuFixture(t)
			ref := Ref{Owner: "owner", Slug: "planned-private", Version: 7, Private: true}
			statuses, correlations := 0, 0
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request cpuVersionRequest
				if err := contracts.Decode(r.Body, &request); err != nil {
					t.Error("invalid bounded exact-version request")
				}
				if request.UserName != ref.Owner || request.KernelSlug != ref.Slug || request.VersionLabel != "v7" {
					t.Error("failure observation lost original exact execution")
				}
				switch r.URL.Path {
				case "/v1/kernels.KernelsApiService/GetKernelSessionStatus":
					statuses++
					if tc.changed == "status-refused" {
						http.Error(w, "synthetic refusal", http.StatusTooManyRequests)
						return
					}
					status, err := json.Marshal(tc.status)
					if err != nil {
						t.Error("invalid fixture status")
						return
					}
					cpuJSON(t, w, cpuStatusResponse{Status: status, FailureMessage: tc.message})
				case "/v1/kernels.KernelsApiService/GetKernel":
					correlations++
					if tc.changed == "refused" {
						http.Error(w, "synthetic refusal", http.StatusTooManyRequests)
						return
					}
					reply := cpuCorrelated(source, ref.Version)
					switch tc.changed {
					case "source":
						reply.Blob.Source += "changed"
					case "input":
						reply.Metadata.DatasetDataSources = []string{"foreign/input"}
					case "version":
						version := int64(8)
						reply.Metadata.CurrentVersionNumber = &version
					case "privacy":
						private := false
						reply.Metadata.IsPrivate = &private
					case "gpu":
						gpu := true
						reply.Metadata.EnableGPU = &gpu
					case "internet":
						internet := !*reply.Metadata.EnableInternet
						reply.Metadata.EnableInternet = &internet
					}
					cpuJSON(t, w, reply)
				default:
					t.Error("failure classification attempted an unauthorized operation")
					http.Error(w, "unexpected operation", http.StatusBadRequest)
				}
			}))
			defer server.Close()
			cfg := cpuConfig(server, &input, source)
			if tc.known {
				known := ref
				if tc.changed == "known-version" {
					known.Version++
				}
				cfg.KnownExecution = &known
			}
			provider, err := NewCPUHTTP(cfg)
			if err != nil {
				t.Fatal("fixture provider configuration failed")
			}
			observation, err := provider.Observe(context.Background(), ref)
			wantError := tc.changed != "" && tc.changed != "known-version"
			if (err != nil) != wantError || observation.FailureReason != tc.want {
				t.Fatal("incorrect qualified allowlisted notebook failure")
			}
			if err != nil && strings.Contains(err.Error(), "PRIVATE") {
				t.Fatal("failure observation error exposed provider content")
			}
			if err := observation.Validate(ref, intent.Key, intent.Stage.Bundle.BundleDigest); err != nil {
				t.Fatal("failure observation lost its original identity")
			}
			wire, err := json.Marshal(observation)
			if err != nil || strings.Contains(string(wire), "PRIVATE") || strings.Contains(string(wire), memory) {
				t.Fatal("observation carried arbitrary raw provider text")
			}
			wantCorrelations := 0
			status, _ := json.Marshal(tc.status)
			if tc.known && tc.changed != "known-version" && tc.changed != "status-refused" && cpuLogicalTerminal(status) {
				wantCorrelations = 1
			}
			if statuses != 1 || correlations != wantCorrelations {
				t.Fatal("failure reason bypassed original bounded status/correlation reads")
			}
		})
	}
}
