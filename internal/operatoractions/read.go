package operatoractions

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
)

// Read snapshots the same bounded, private advisory file maintained by AddAll.
// Atomic writers let a reader keep one complete inode without holding a lock
// throughout a potentially long operator download. Reading changes no markers.
func Read(path string) (actions contracts.DownloadActions, resultErr error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || strings.ContainsAny(path, "\x00\r\n") {
		return actions, errors.New("canonical absolute action-file path required")
	}
	parent, err := PrivateDirectory(filepath.Dir(path))
	if err != nil {
		return actions, err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return actions, err
	}
	defer func() { resultErr = errors.Join(resultErr, root.Close()) }()
	file, err := root.OpenFile(filepath.Base(path), os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return actions, err
	}
	defer func() { resultErr = errors.Join(resultErr, file.Close()) }()
	if err = privateFile(file); err != nil {
		return actions, err
	}
	if err = contracts.Decode(file, &actions); err != nil {
		return actions, err
	}
	return actions, actions.Validate()
}
