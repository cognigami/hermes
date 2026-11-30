package kaggle

import (
	"io"
	"sync"
)

// net/http permits a RoundTripper to consume/close a request body after Do
// returns. This small guard lets the upload owner stop future reads and join
// an in-progress read before closing its catalog file or releasing its charge.
// The source is supplied already bounded to the authorized file section. This
// guard does not own/close that file; the upload owner closes it after Close.
type cpuInputBody struct {
	mu     sync.Mutex
	source io.Reader
	closed bool
	read   int64
}

func (b *cpuInputBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, io.ErrClosedPipe
	}
	n, err := b.source.Read(p)
	b.read += int64(n)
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
