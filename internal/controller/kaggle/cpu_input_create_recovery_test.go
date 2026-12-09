package kaggle

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"testing"
)

func TestCPUInputStageUnknownCreateRecoversOnlyFromExactReadiness(t *testing.T) {
	for _, mode := range []string{"", "absent", "not-ready", "wrong-owner", "wrong-ref", "public", "omitted-private", "version-two", "missing-versions", "missing-version-status", "numeric-status", "history-case-status", "extra-file", "missing-file", "duplicate-file", "unknown-size", "size-mismatch", "cursor-cycle"} {
		t.Run("metadata="+mode, func(t *testing.T) {
			f := cpuStageNew(t)
			f.mode = "create-ambiguous"
			result, err := f.stage()
			if !errors.Is(err, ErrCPUInputUnresolved) || result.Ready || result.Input != nil || f.inspections != 0 {
				t.Fatal("ambiguous Create must remain unresolved in its original step", err)
			}
			before := f.state()
			if !before.DatasetCreateStarted || before.CreateAcknowledged {
				t.Fatal("fixture did not preserve unknown original Create")
			}
			for _, upload := range before.Uploads {
				if !upload.Complete {
					t.Fatal("recovery fixture requires every upload durably complete")
				}
			}
			starts, puts := append([]int(nil), f.starts...), append([]int(nil), f.puts...)
			saves, opened := f.saves, len(f.opened)
			f.mode = mode
			result, err = f.stage() // Fresh provider from the full original checkpoint.
			if mode == "" {
				want := Ref{Owner: before.Dataset.Owner, Slug: before.Dataset.Slug, Version: 1, Private: true}
				if err != nil || !result.Ready || result.Input == nil || *result.Input != want || result.Validate(f.plan) != nil || f.inspections != 4 {
					t.Fatal("exact private v1 metadata and complete inventory did not resolve readiness", err)
				}
			} else if !errors.Is(err, ErrCPUInputUnresolved) || result.Ready || f.inspections == 0 {
				t.Fatal("absent, nonready or different dataset evidence became ready or was not inspected", err)
			}
			if !reflect.DeepEqual(before, f.state()) || f.saves != saves || len(f.opened) != opened || f.creates != 1 || !reflect.DeepEqual(starts, f.starts) || !reflect.DeepEqual(puts, f.puts) {
				t.Fatal("read-only recovery changed ACK/checkpoint or repeated a mutation/catalog read")
			}
			cpuStageAssertClosed(t, f)
		})
	}
}

func TestCPUInputStageUnknownCreateInspectionRetainsIndependentCloseFailure(t *testing.T) {
	f := cpuStageNew(t)
	f.mode = "create-ambiguous"
	if _, err := f.stage(); !errors.Is(err, ErrCPUInputUnresolved) {
		t.Fatal(err)
	}
	before, saves := f.state(), f.saves
	f.mode = ""
	cfg := f.config()
	base := cfg.Client.Transport
	failure := errors.New("independent metadata close failure")
	cfg.Client.Transport = cpuInputRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		response, err := base.RoundTrip(r)
		if response != nil {
			response.Body = cpuStageCloseBody{response.Body, failure}
		}
		return response, err
	})
	p, err := NewCPUHTTP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	result, err := p.Stage(context.Background(), f.plan)
	if !errors.Is(err, failure) || !errors.Is(err, ErrCPUInputUnresolved) || result.Ready || f.inspections != 1 || f.creates != 1 || f.saves != saves || !reflect.DeepEqual(before, f.state()) {
		t.Fatal("recovery masked independent Close failure or changed uncertainty", err)
	}
	cpuStageAssertSingleEffects(t, f)
}
