// Package operatoractions maintains one bounded local advisory action file.
// It performs no provider operation and grants no execution/accounting authority.
package operatoractions

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
)

// PrivateDirectory checks an existing current-UID private directory. It never
// creates directories or repairs permissions. The returned path is canonical.
func PrivateDirectory(path string) (string, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || strings.ContainsAny(path, "\x00\r\n") {
		return "", errors.New("canonical absolute private local directory required")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
		return "", errors.New("action directory must be a real private directory")
	}
	directory, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer directory.Close()
	var stat unix.Stat_t
	if err = unix.Fstat(int(directory.Fd()), &stat); err != nil {
		return "", err
	}
	if stat.Uid != uint32(os.Getuid()) {
		return "", errors.New("action directory must belong to the current operator")
	}
	return filepath.EvalSymlinks(path)
}
func privateFile(file *os.File) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	var stat unix.Stat_t
	if err = unix.Fstat(int(file.Fd()), &stat); err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || stat.Uid != uint32(os.Getuid()) {
		return errors.New("action/lock must be a current-operator regular 0600 file")
	}
	return nil
}

// Add is the single-action form of AddAll.
func Add(path string, action contracts.DownloadAction) error {
	return AddAll(path, []contracts.DownloadAction{action})
}

// AddAll validates and merges one set under one lock/read, preserving all human
// states on exact replay and every unrelated record. Duplicate/conflicting input
// or corrupt/full files fail without replacing action data. Only a changed set
// causes one atomic replacement. Empty input performs no filesystem operation.
func AddAll(path string, actions []contracts.DownloadAction) error {
	if len(actions) == 0 {
		return nil
	}
	if !filepath.IsAbs(path) || filepath.Clean(path) != path || strings.ContainsAny(path, "\x00\r\n") {
		return errors.New("canonical absolute action-file path required")
	}
	parent, err := PrivateDirectory(filepath.Dir(path))
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer root.Close()
	name := filepath.Base(path)
	lock, err := root.OpenFile(name+".lock", os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err = privateFile(lock); err != nil {
		return err
	}
	if info, e := lock.Stat(); e != nil || info.Size() != 0 {
		return errors.New("action lock must be empty")
	}
	if err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return errors.New("action file is currently locked")
	}
	file := contracts.DownloadActions{SchemaVersion: 1, Actions: []contracts.DownloadAction{}}
	source, err := root.OpenFile(name, os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err == nil {
		if err = privateFile(source); err == nil {
			err = contracts.Decode(source, &file)
		}
		if err = errors.Join(err, source.Close()); err != nil {
			return err
		}
		if err = file.Validate(); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err = (contracts.DownloadActions{SchemaVersion: contracts.Version, Actions: actions}).Validate(); err != nil {
		return err
	}
	existing := make(map[string]contracts.DownloadAction, len(file.Actions))
	for _, action := range file.Actions {
		existing[action.ID] = action
	}
	changed := false
	for _, action := range actions {
		if same, found := existing[action.ID]; found {
			same.HumanState = action.HumanState
			// Validated manual/automatic download reasons are advisory. Preserve
			// the first reason along with its human state, never its bound target.
			if same.Kind == "manual_saved_outputs" && action.Kind == same.Kind {
				same.ReasonCode = action.ReasonCode
			}
			first, _ := contracts.Digest(same)
			second, _ := contracts.Digest(action)
			if first != second {
				return errors.New("action identity or destination is already bound")
			}
			continue
		}
		file.Actions = append(file.Actions, action)
		changed = true
	}
	if !changed {
		return nil
	}
	body, err := json.Marshal(file)
	if err != nil {
		return err
	}
	if len(body) > contracts.MaxMetadataBytes {
		return errors.New("action file is full; archive completed entries before adding requests")
	}
	return replace(root, name, body)
}

// The replacement sequence is the existing finite CLI writer's replace path:
// exclusive 0600 temporary, file sync, rename, then directory sync under lock.
func replace(root *os.Root, name string, body []byte) error {
	temporary := ".operator-action-" + rand.Text()
	file, err := root.OpenFile(temporary, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(temporary)
	if _, err = file.Write(body); err != nil {
		return errors.Join(err, file.Close())
	}
	if err = file.Sync(); err != nil {
		return errors.Join(err, file.Close())
	}
	if err = file.Close(); err != nil {
		return err
	}
	if err = root.Rename(temporary, name); err != nil {
		return err
	}
	directory, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}
