package agent

// These private types describe origin and a completed local disposition, not
// controller retry authority. Only actual application protocol/exit/deadline
// sites construct applicationFailure; store, cleanup and ownership errors don't.
type applicationFailure struct{ cause error }

func (e *applicationFailure) Error() string { return e.cause.Error() }
func (e *applicationFailure) Unwrap() error { return e.cause }
func applicationError(err error) error {
	if err == nil {
		return nil
	}
	return &applicationFailure{cause: err}
}

type completedAssignmentFailure struct{ cause error }

func (e *completedAssignmentFailure) Error() string { return e.cause.Error() }
func (e *completedAssignmentFailure) Unwrap() error { return e.cause }
func completedAssignment(err error) bool {
	_, ok := err.(*completedAssignmentFailure)
	return ok // An outer mixed join is deliberately NOT assignment-local.
}
