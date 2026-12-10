package kaggle

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func cpuOmitExecutionClocks(plan *StagePlan) {
	bundle := &plan.Bundle.Bundle
	bundle.KaggleCPU.Profile.MaxSessionSeconds = 0
	for i := range bundle.Members {
		member := &bundle.Members[i]
		member.Work.Assignment.StopNewUnitsAt = time.Time{}
		member.Work.Assignment.TerminateAt = time.Time{}
		member.Work.Assignment.HandoffDeadline = time.Time{}
		member.AssignmentDigest, _ = contracts.Digest(*member.Work.Assignment)
	}
	plan.Bundle.BundleDigest, _ = contracts.Digest(*bundle)
}

func TestCPUClockOmissionSaveRequestOmitsTimeoutAndKeepsLegacyBytes(t *testing.T) {
	legacy := cpuSaveRequest{Slug: "owner/notebook", NewTitle: "notebook", Text: "inert", Language: "python", KernelType: "script", SessionTimeoutSeconds: 3600}
	body, err := json.Marshal(legacy)
	const expected = `{"slug":"owner/notebook","newTitle":"notebook","text":"inert","language":"python","kernelType":"script","datasetDataSources":null,"kernelDataSources":null,"competitionDataSources":null,"modelDataSources":null,"isPrivate":false,"enableGpu":false,"enableTpu":false,"enableInternet":false,"sessionTimeoutSeconds":3600,"machineShape":""}`
	if err != nil || string(body) != expected {
		t.Fatal("legacy SaveKernel serialization changed", string(body), err)
	}
	for _, omitted := range []bool{false, true} {
		t.Run(map[bool]string{false: "legacy", true: "omitted"}[omitted], func(t *testing.T) {
			intent, input, source := cpuFixture(t)
			if omitted {
				cpuOmitExecutionClocks(&intent.Stage)
				input.BundleDigest = intent.Stage.Bundle.BundleDigest
				input.ProfileDigest, _ = contracts.Digest(intent.Stage.Bundle.Bundle.KaggleCPU.Profile)
				binding, err := CPUInputBinding(intent.Stage, input, intent.Key)
				if err != nil {
					t.Fatal(err)
				}
				binding.PublicationPrefix = "compact"
				source, err = BindCPUPreparedSource(binding, "print('inert clock omission fixture')\n")
				if err != nil {
					t.Fatal(err)
				}
			}
			var saves int
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/SaveKernel") {
					saves++
					var request map[string]json.RawMessage
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Error(err)
					}
					value, present := request["sessionTimeoutSeconds"]
					if omitted && present || !omitted && (!present || string(value) != "3600") {
						t.Error("SaveKernel timeout omission/legacy authority changed", present, string(value))
					}
					cpuJSON(t, w, map[string]any{"ref": "owner/planned-private", "versionNumber": 7, "kernelId": 99})
					return
				}
				if !strings.HasSuffix(r.URL.Path, "/GetKernel") {
					t.Error("unexpected provider method")
				}
				cpuJSON(t, w, cpuCorrelated(source, 7))
			}))
			defer server.Close()
			p, err := NewCPUHTTP(cpuConfig(server, &input, source))
			if err != nil {
				t.Fatal(err)
			}
			result, err := p.Submit(context.Background(), intent)
			if err != nil || saves != 1 || result.Disposition != Found || result.Execution == nil || result.Execution.Version != 7 {
				t.Fatal("valid clock form refused normal exact-version submission", result, err)
			}
		})
	}
}

func TestCPUClockOmissionInputEffectsAndUnknownCheckpointStayBounded(t *testing.T) {
	for _, mode := range []string{"", "start-ambiguous"} {
		t.Run(map[string]string{"": "ready", "start-ambiguous": "unknown_upload"}[mode], func(t *testing.T) {
			f := cpuStageNew(t)
			cpuOmitExecutionClocks(&f.plan)
			var err error
			f.manifest, err = BuildCPUInputManifest(f.plan, f.agent)
			if err != nil {
				t.Fatal(err)
			}
			body, _ := json.Marshal(f.manifest)
			f.journal.Manifest = contracts.Artifact{Digest: contracts.Hash(body), Size: int64(len(body)), MediaType: "application/json"}
			f.mode = mode
			result, err := f.stage()
			if mode == "" {
				if err != nil || !result.Ready || f.creates != 1 || f.starts[0] != 1 {
					t.Fatal("omitted clocks blocked ordinary staging effects", result, err)
				}
				return
			}
			if !errors.Is(err, ErrCPUInputUnresolved) || result.Ready || f.starts[0] != 1 || f.creates != 0 {
				t.Fatal("unknown upload was mistaken for expiry/success", result, err)
			}
			before, starts := f.state(), append([]int(nil), f.starts...)
			result, err = f.stage()
			if !errors.Is(err, ErrCPUInputUnresolved) || result.Ready || !reflect.DeepEqual(before, f.state()) || !reflect.DeepEqual(starts, f.starts) || f.creates != 0 {
				t.Fatal("fresh snapshot repeated original unknown effect", result, err)
			}
		})
	}
}
