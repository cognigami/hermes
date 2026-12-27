package kaggle

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"testing"

	"hermes/internal/contracts"
	"hermes/internal/platform"
)

func TestCPUInputStageOpenErrorOrigin(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cause  error
		cancel bool
	}{
		{name: "local-EOF", cause: io.EOF},
		{name: "local-cancellation-with-live-context", cause: context.Canceled},
		{name: "original-context-cancellation", cause: context.Canceled, cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := cpuStageNew(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cfg := f.config()
			cfg.InputStaging.OpenArtifact = func(context.Context, contracts.Artifact) (*os.File, error) {
				if tc.cancel {
					cancel()
				}
				return nil, tc.cause
			}
			provider, err := NewCPUHTTP(cfg)
			if err != nil {
				t.Fatal(err)
			}
			result, err := provider.Stage(ctx, f.plan)
			var local *CPUInputLocalError
			if !errors.Is(err, tc.cause) || errors.As(err, &local) == tc.cancel || result.Ready || f.puts[0] != 0 || f.creates != 0 {
				t.Fatal("local open failure or original context cancellation lost its origin")
			}
		})
	}
}

func TestCPUInputLocalCancellationOriginSurvivesFilters(t *testing.T) {
	cause := &url.Error{Op: "Put", URL: "https://synthetic.invalid/PRIVATE-CAPABILITY", Err: context.Canceled}
	local := &CPUInputLocalError{cause: cause}
	for _, err := range []error{local, fmt.Errorf("owned operation: %w", local), errors.Join(context.Canceled, local)} {
		var original *url.Error
		if !errors.Is(err, context.Canceled) || !errors.As(err, &original) || original != cause || platform.IsPureCancellation(err) {
			t.Fatal("local origin or original structured cause was lost at cancellation disposition")
		}
		if strings.Contains(err.Error(), "PRIVATE-CAPABILITY") || strings.Contains(err.Error(), "https://") {
			t.Fatal("local-origin error exposed the underlying capability")
		}
	}
	if !platform.IsPureCancellation(cause) || !platform.IsPureCancellation(context.Canceled) {
		t.Fatal("ordinary cancellation control was not recognized")
	}
}

func TestCPUInputEOFQualifierRejectsLocalAndUnknownSiblings(t *testing.T) {
	for _, cause := range []error{
		&CPUInputLocalError{cause: io.EOF},
		&CPUResponseCloseError{cause: io.ErrUnexpectedEOF},
		errors.Join(io.EOF, &CPUInputLocalError{cause: context.Canceled}),
		errors.Join(io.EOF, errors.New("independent local failure")),
	} {
		if cpuInputOnlyEOF(cause) {
			t.Fatal("EOF qualification concealed a known local or unknown sibling")
		}
	}
}
