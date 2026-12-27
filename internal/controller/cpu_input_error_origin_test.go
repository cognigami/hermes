package controller

import (
	"context"
	"errors"
	"io"
	"net/url"
	"testing"

	"hermes/internal/controller/kaggle"
)

func TestCPUInputEOFClassificationRequiresQualifiedOrigin(t *testing.T) {
	for _, cause := range []error{io.EOF, io.ErrUnexpectedEOF, &url.Error{Op: "Put", URL: "https://synthetic.invalid/PRIVATE-CAPABILITY", Err: io.EOF}} {
		if managedCPUExpectedCause(errors.Join(kaggle.ErrCPUInputUnresolved, cause)) {
			t.Fatal("unmarked EOF became operational from an unresolved/net.Error wrapper")
		}
	}
	qualified := &kaggle.CPUInputPUTEOFError{}
	if !managedCPUExpectedCause(errors.Join(kaggle.ErrCPUInputUnresolved, qualified)) {
		t.Fatal("qualified PUT EOF did not remain operational")
	}
	for _, local := range []error{&kaggle.CPUInputLocalError{}, &kaggle.CPUResponseCloseError{}, io.EOF, errors.New("independent local failure")} {
		if managedCPUExpectedCause(errors.Join(kaggle.ErrCPUInputUnresolved, qualified, context.Canceled, local)) {
			t.Fatal("qualified remote/cancellation branch concealed an independent local failure")
		}
	}
}
