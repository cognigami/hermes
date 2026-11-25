//go:build darwin

package agent

import (
	"errors"
	"golang.org/x/sys/unix"
)

// Native fixture tests exercise the same real-free-space-only boundary; this
// helper does not permit running a Linux Kaggle batch on Darwin.
func kaggleFilesystemAvailable(root string) (int64, error) {
	var fs unix.Statfs_t
	if e := unix.Statfs(root, &fs); e != nil {
		return 0, e
	}
	if fs.Bsize <= 0 || fs.Bavail > fs.Blocks {
		return 0, errors.New("invalid actual filesystem capacity")
	}
	return kaggleAvailableBytes(fs.Bavail, uint64(fs.Bsize))
}
