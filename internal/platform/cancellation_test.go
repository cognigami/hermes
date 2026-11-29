package platform

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
)

type emptyCancellationJoin struct{}

func (emptyCancellationJoin) Error() string   { return "empty join" }
func (emptyCancellationJoin) Unwrap() []error { return nil }

type emptyCancellationWrapper struct{}

func (emptyCancellationWrapper) Error() string { return "empty wrapper" }
func (emptyCancellationWrapper) Unwrap() error { return nil }

func TestIsPureCancellation(t *testing.T) {
	fatal := errors.New("child persistence failure")
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"direct", context.Canceled, true},
		{"wrapped", fmt.Errorf("loop: %w", context.Canceled), true},
		{"all-joined", errors.Join(context.Canceled, fmt.Errorf("nested: %w", context.Canceled)), true},
		{"fatal", fatal, false},
		{"mixed-first", errors.Join(context.Canceled, fatal), false},
		{"mixed-last", errors.Join(fatal, context.Canceled), false},
		{"nested-mixed", fmt.Errorf("finish: %w", errors.Join(context.Canceled, errors.Join(context.Canceled, fatal))), false},
		{"sql-sibling", errors.Join(context.Canceled, sql.ErrTxDone), false},
		{"deadline", context.DeadlineExceeded, false},
		{"mixed-deadline", errors.Join(context.Canceled, context.DeadlineExceeded), false},
		{"empty-join", emptyCancellationJoin{}, false},
		{"empty-wrapper", emptyCancellationWrapper{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsPureCancellation(tc.err); got != tc.want {
				t.Fatalf("got %v, want %v for %v", got, tc.want, tc.err)
			}
		})
	}
}
