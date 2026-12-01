package kaggle

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestCPUCapacityRefusalRequiresExactCleanDecodedResponse(t *testing.T) {
	for _, mode := range []string{"exact", "omitted-zero", "disabled", "other-number", "lowercase", "kernel", "negative-kernel", "version", "negative-version", "ref", "url", "dataset", "kernel-source", "competition", "model", "unknown-field", "truncated", "429", "500", "read-fatal", "close-fatal", "transport"} {
		t.Run(mode, func(t *testing.T) {
			intent, input, source := cpuFixture(t)
			reply := map[string]any{"error": "Maximum batch CPU session count of 5 reached", "kernelId": 0, "versionNumber": 0, "ref": "", "url": ""}
			status := http.StatusOK
			switch mode {
			case "omitted-zero":
				delete(reply, "kernelId")
				delete(reply, "versionNumber")
			case "other-number":
				reply["error"] = "Maximum batch CPU session count of 6 reached"
			case "lowercase":
				reply["error"] = "maximum batch CPU session count of 5 reached"
			case "kernel":
				reply["kernelId"] = 99
			case "negative-kernel":
				reply["kernelId"] = -1
			case "version":
				reply["versionNumber"] = 7
			case "negative-version":
				reply["versionNumber"] = -1
			case "ref":
				reply["ref"] = "owner/planned-private"
			case "url":
				reply["url"] = "https://www.kaggle.com/code/owner/planned-private"
			case "dataset":
				reply["invalidDatasetSources"] = []string{"foreign"}
			case "kernel-source":
				reply["invalidKernelSources"] = []string{"foreign"}
			case "competition":
				reply["invalidCompetitionSources"] = []string{"foreign"}
			case "model":
				reply["invalidModelSources"] = []string{"foreign"}
			case "unknown-field":
				reply["unrecognizedAdmissionState"] = true
			case "429":
				status = http.StatusTooManyRequests
			case "500":
				status = http.StatusInternalServerError
			}
			encoded, err := json.Marshal(reply)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "truncated" {
				encoded = encoded[:len(encoded)-1]
			}
			fatal := errors.New("independent synthetic failure")
			body := &perryRemoteBody{Reader: strings.NewReader(string(encoded))}
			if mode == "read-fatal" {
				body.Reader = io.MultiReader(body.Reader, perryRemoteFailedReader{fatal})
			}
			if mode == "close-fatal" {
				body.closeErr = fatal
			}
			calls := 0
			cfg := CPUHTTPConfig{Endpoint: "https://api.invalid", Client: &http.Client{Transport: perryRemoteRoundTripper(func(r *http.Request) (*http.Response, error) {
				calls++
				if !strings.HasSuffix(r.URL.Path, "/SaveKernel") || calls != 1 {
					t.Error("refusal unexpectedly retried or correlated")
				}
				if mode == "transport" {
					return nil, fatal
				}
				return &http.Response{StatusCode: status, Header: http.Header{}, Body: body}, nil
			})}, Authorize: func(*http.Request) error { return nil }, QualifiedInput: &input, Source: source, MaxSourceBytes: MaxPreparedSourceBytes, MaxOutputBytes: 1024, Owner: "owner", Slug: "planned-private", CapacityRefusalCooldown: 7 * time.Second}
			if mode == "disabled" {
				cfg.CapacityRefusalCooldown = 0
			}
			provider, err := NewCPUHTTP(cfg)
			if err != nil {
				t.Fatal(err)
			}
			result, err := provider.Submit(context.Background(), intent)
			if calls != 1 {
				t.Fatal("submission request count", calls)
			}
			positive := mode == "exact" || mode == "omitted-zero"
			if positive {
				if err != ErrCPUCapacityRefused || result.Disposition != NotDispatched || result.NoDispatchReason != CPUCapacityRefusal || result.RetryAfter != 7*time.Second || result.Execution != nil || result.CandidateExecution != nil {
					t.Fatal("qualified refusal lost", result, err)
				}
				if err = result.Validate(intent); err != nil {
					t.Fatal(err)
				}
			} else if result.Disposition == NotDispatched || result.NoDispatchReason != "" || errors.Is(err, ErrCPUCapacityRefused) || err == nil {
				t.Fatal("uncertain or contradictory response authorized no-execution", result, err)
			}
			if (mode == "close-fatal" || mode == "read-fatal" || mode == "transport") && !errors.Is(err, fatal) {
				t.Fatal("independent error lost", err)
			}
			cfg.CapacityRefusalCooldown = -time.Nanosecond
			if _, err = NewCPUHTTP(cfg); err == nil {
				t.Fatal("negative refusal cooldown accepted")
			}
		})
	}
}
