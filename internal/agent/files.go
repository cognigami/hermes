package agent

import (
	"errors"
	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
	"os"
	"path/filepath"
)

// Open nonblocking before fstat: opening a FIFO for reading can otherwise wait
// forever even after the application process/context has been terminated.
func openRegular(root *os.Root, path string) (*os.File, error) {
	if !contracts.ValidPath(path) {
		return nil, applicationError(errors.New("invalid application file path"))
	}
	f, e := root.OpenFile(filepath.FromSlash(path), os.O_RDONLY|unix.O_NONBLOCK, 0)
	if e != nil {
		if errors.Is(e, os.ErrNotExist) || errors.Is(e, os.ErrPermission) {
			return nil, applicationError(e)
		}
		return nil, e
	}
	info, e := f.Stat()
	if e != nil {
		return nil, errors.Join(e, f.Close())
	}
	if !info.Mode().IsRegular() {
		failure := applicationError(errors.New("application output is not a regular file"))
		if err := f.Close(); err != nil {
			return nil, errors.Join(failure, err)
		}
		return nil, failure
	}
	return f, nil
}
