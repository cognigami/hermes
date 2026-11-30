package kaggle

import (
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCPUInputBodyCloseStopsLateTransportReads(t *testing.T) {
	body := &cpuInputBody{source: strings.NewReader("verified bytes")}
	var first [3]byte
	if n, err := body.Read(first[:]); n != 3 || err != nil {
		t.Fatal("source read failed", n, err)
	}
	if err := body.Close(); err != nil {
		t.Fatal(err)
	}
	if err := body.Close(); err != nil {
		t.Fatal("close must be idempotent", err)
	}
	if n, err := body.Read(first[:]); n != 0 || !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal("late transport read reached the source", n, err)
	}
	if body.bytesRead() != 3 {
		t.Fatal("close or late read changed byte accounting")
	}
}

type cpuHeldBodyReader struct {
	started chan struct{}
	release chan struct{}
	calls   atomic.Int64
}

func (r *cpuHeldBodyReader) Read(p []byte) (int, error) {
	r.calls.Add(1)
	close(r.started)
	<-r.release
	p[0] = 'x'
	return 1, io.ErrUnexpectedEOF
}

func TestCPUInputBodyCloseJoinsCurrentReadBeforeSourceRelease(t *testing.T) {
	source := &cpuHeldBodyReader{started: make(chan struct{}), release: make(chan struct{})}
	body := &cpuInputBody{source: source}
	readDone, closeStarted, closeDone := make(chan error, 1), make(chan struct{}), make(chan error, 1)
	var release sync.Once
	unblock := func() { release.Do(func() { close(source.release) }) }
	go func() { var one [1]byte; _, err := body.Read(one[:]); readDone <- err }()
	go func() { <-source.started; close(closeStarted); closeDone <- body.Close() }()
	t.Cleanup(func() {
		unblock()
		select {
		case err := <-readDone:
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Error("source IO failure was lost", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("body read not joined")
		}
		select {
		case err := <-closeDone:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("body close not joined")
		}
	})
	select {
	case <-closeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("source read and closer did not start")
	}
	select {
	case <-closeDone:
		t.Fatal("Close released ownership over an active read")
	default:
	}
	unblock()
	// Leave both completion results for cleanup. A second idempotent Close
	// must itself wait for the same source-facing read to finish.
	if err := body.Close(); err != nil {
		t.Fatal(err)
	}
	if body.bytesRead() != 1 {
		t.Fatal("active read was not finished before close returned")
	}
	var one [1]byte
	if n, err := body.Read(one[:]); n != 0 || !errors.Is(err, io.ErrClosedPipe) || source.calls.Load() != 1 {
		t.Fatal("late read reused a released source", n, err)
	}
}
