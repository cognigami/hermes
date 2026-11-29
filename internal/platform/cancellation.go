package platform

import "context"

// IsPureCancellation reports whether every error leaf is context.Canceled.
// A cancellation must never hide a joined persistence, cleanup or child failure.
// Nil and deadlines are not ordinary explicit cancellation.
func IsPureCancellation(err error) bool {
	if err == context.Canceled {
		return true
	}
	if many, ok := err.(interface{ Unwrap() []error }); ok {
		children := many.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !IsPureCancellation(child) {
				return false
			}
		}
		return true
	}
	if one, ok := err.(interface{ Unwrap() error }); ok {
		return IsPureCancellation(one.Unwrap())
	}
	return false
}
