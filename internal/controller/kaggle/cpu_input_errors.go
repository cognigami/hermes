package kaggle

import (
	"errors"
	"io"
)

// CPUInputPUTError carries only owning-boundary diagnostic facts from a failed
// one-shot PUT, after its body/response/file cleanup. These facts do not classify
// the error or establish delivery/commit. Unwrap preserves every original cause;
// callers must never log those causes, which may contain capabilities or paths.
// EOFQualified may coexist with an independently fatal FileCloseError.
type CPUInputPUTError struct {
	DoError            bool
	EOFQualified       bool
	SourceError        bool
	FileCloseError     bool
	ResponseCloseError bool
	cause              error
}

func (e *CPUInputPUTError) Error() string { return "CPU input API operation failed" }
func (e *CPUInputPUTError) Unwrap() error { return e.cause }

// CPUInputPUTEOFError marks an incomplete PUT reply only after the complete
// authorized source was consumed without a local read failure, and Do's error
// tree contained only EOF/UnexpectedEOF leaves. It proves neither remote cause
// nor delivery/commit, and never authorizes replay of the uncertain upload.
// Source and cleanup failures stay separate, independently classified siblings.
type CPUInputPUTEOFError struct{ cause error }

func (e *CPUInputPUTEOFError) Error() string { return "CPU input upload reply incomplete" }
func (e *CPUInputPUTEOFError) Unwrap() error { return e.cause }

// CPUInputPUTTransportError marks only a fully consumed, nonempty PUT made by
// our privately constructed standard transport under a live, untraced context,
// after clean owned source/file cleanup. It is operation-origin uncertainty,
// not EOF, a network root cause, remote delivery/commit or replay authority.
// Independent outer cleanup/checkpoint/metadata/finish causes stay separate.
type CPUInputPUTTransportError struct{ cause error }

func (e *CPUInputPUTTransportError) Error() string {
	return "CPU input upload transport outcome unresolved"
}
func (e *CPUInputPUTTransportError) Unwrap() error { return e.cause }

var errCPUInputLocalFailure = errors.New("CPU input local operation failed")

// CPUInputLocalError preserves local source, cleanup and checkpoint failures as
// fatal even when their underlying error resembles operational transport IO.
// Its non-cancellation leaf also retains origin through generic cancellation
// filters, without losing errors.Is/As identity for the original cause.
// Causes may contain capability URLs or private paths; never print them.
type CPUInputLocalError struct{ cause error }

func (e *CPUInputLocalError) Error() string { return errCPUInputLocalFailure.Error() }
func (e *CPUInputLocalError) Unwrap() error {
	return errors.Join(errCPUInputLocalFailure, e.cause)
}

func cpuInputOnlyEOF(err error) bool {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return true
	}
	switch err.(type) {
	case *CPUInputLocalError, *CPUResponseCloseError:
		return false
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		if len(causes) == 0 {
			return false
		}
		for _, cause := range causes {
			if !cpuInputOnlyEOF(cause) {
				return false
			}
		}
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		return cpuInputOnlyEOF(wrapped.Unwrap())
	}
	return false
}
