//go:build linux

package agent

import (
	"errors"
	"golang.org/x/sys/unix"
)

func kaggleFilesystemAvailable(root string) (int64, error) {
	var fs unix.Statfs_t
	if e := unix.Statfs(root, &fs); e != nil {
		return 0, e
	}
	if fs.Frsize <= 0 || fs.Bavail > fs.Blocks {
		return 0, errors.New("invalid actual Kaggle filesystem capacity")
	}
	return kaggleAvailableBytes(fs.Bavail, uint64(fs.Frsize))
}
