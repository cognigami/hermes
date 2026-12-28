package kaggle

// CPUDiagnosticSizeError marks only the bounded optional memory-diagnostics
// output's byte limit. It does not classify scientific/archive output limits,
// incomplete remote reads, local failures or cleanup outcomes as optional.
type CPUDiagnosticSizeError struct{}

func (*CPUDiagnosticSizeError) Error() string { return "CPU optional diagnostics byte bound exceeded" }

// IsCleanCPUDiagnosticSizeError accepts only actual size-limit leaves and joins
// composed entirely of those leaves. Any read/Close/local/other wrapper or cause
// makes the result unclean; generic errors.Is/As would lose that distinction.
// Call at the owned response boundary, before adding local context wrappers.
func IsCleanCPUDiagnosticSizeError(err error) bool {
	if bound, ok := err.(*CPUDiagnosticSizeError); ok {
		return bound != nil
	}
	if many, ok := err.(interface{ Unwrap() []error }); ok {
		children := many.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !IsCleanCPUDiagnosticSizeError(child) {
				return false
			}
		}
		return true
	}
	return false
}
