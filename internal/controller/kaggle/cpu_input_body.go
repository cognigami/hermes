package kaggle

import (
	"errors"
	"io"
	"sync"
)

// net/http permits a RoundTripper to consume/close a request body after Do
// returns. This small guard lets the upload owner stop future reads and join
// an in-progress read before closing its catalog file or releasing its charge.
// The source is supplied already bounded to the authorized file section. This
// guard does not own/close that file; the upload owner closes it after Close.
type cpuInputBody struct {
	mu       sync.Mutex
	source   io.Reader
	expected int64
	closed   bool
	read     int64
	readErr  error
}

func (b *cpuInputBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, io.ErrClosedPipe
	}
	n, err := b.source.Read(p)
	b.read += int64(n)
	// EOF is normal only at the authorized boundary. Preserve any local
	// failure even if Do later replaces it or returns a different error.
	if err != nil && (err != io.EOF || b.read < b.expected) {
		err = &CPUInputLocalError{cause: err}
		b.readErr = errors.Join(b.readErr, err)
	}
	return n, err
}

func (b *cpuInputBody) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return nil
}

func (b *cpuInputBody) bytesRead() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.read
}

func (b *cpuInputBody) sourceError() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.readErr
}
