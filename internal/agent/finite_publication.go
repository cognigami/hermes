package agent

import (
	"context"
	"database/sql"
	"errors"
	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const publicationGuard = ".hermes-publication.lock"

// One held, marker-bound publication directory; never a store registry.
type finitePublication struct {
	path                    string
	device, inode           uint64
	guardDevice, guardInode uint64
	fs                      *os.Root
	guard                   *os.File
	digest                  string
	// Only fixtures replace this syscall result to exercise destination-full IO.
	testAvailable func(string) (int64, error)
}

func (p *finitePublication) availableBytes() (int64, error) {
	if e := p.checkPath(); e != nil {
		return 0, e
	}
	if p.testAvailable != nil {
		return p.testAvailable(p.path)
	}
	return kaggleFilesystemAvailable(p.path)
}
func (p *finitePublication) Close() error {
	var result error
	if p.guard != nil {
		result = p.guard.Close()
		p.guard = nil
	}
	if p.fs != nil {
		e := p.fs.Close()
		p.fs = nil
		if result == nil {
			result = e
		}
	}
	return result
}
func publicationIdentity(file *os.File) (uint64, uint64, error) {
	var stat unix.Stat_t
	if e := unix.Fstat(int(file.Fd()), &stat); e != nil {
		return 0, 0, e
	}
	return uint64(stat.Dev), uint64(stat.Ino), nil
}
func readFixedSession(root *os.Root) (*kaggleFixedSession, error) {
	file, e := openRegular(root, "kaggle-cpu-session.json")
	if errors.Is(e, os.ErrNotExist) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	defer file.Close()
	var marker kaggleFixedSession
	if e = contracts.Decode(file, &marker); e != nil {
		return nil, e
	}
	if marker.MemoryDiagnosticsVersion != 0 && marker.MemoryDiagnosticsVersion != contracts.MemoryDiagnosticsVersion {
		return nil, errors.New("unsupported fixed memory diagnostics version")
	}
	return &marker, nil
}
func (h *host) requirePublicationLedger() error {
	root, e := os.OpenRoot(h.cfg.Root)
	if e != nil {
		return e
	}
	defer root.Close()
	marker, e := readFixedSession(root)
	if e != nil {
		return e
	}
	if marker == nil || marker.PublicationRoot == "" {
		return nil
	}
	info, e := root.Lstat("spool.sqlite")
	if e != nil {
		return errors.New("bound compact publication lost its retained-byte ledger")
	}
	if !info.Mode().IsRegular() {
		return errors.New("compact publication ledger is not regular")
	}
	return nil
}
func openPublicationDirectory(private, path, digest string) (*finitePublication, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, errors.New("canonical absolute compact publication directory required")
	}
	info, e := os.Lstat(path)
	if e != nil {
		return nil, e
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("compact publication root must be a real directory")
	}
	canonical, e := filepath.EvalSymlinks(path)
	if e != nil {
		return nil, e
	}
	canonical, e = filepath.Abs(canonical)
	if e != nil {
		return nil, e
	}
	actualPrivate, e := filepath.EvalSymlinks(private)
	if e != nil {
		return nil, e
	}
	if e = validatePublicationPaths(actualPrivate, canonical); e != nil {
		return nil, e
	}
	root, e := os.OpenRoot(canonical)
	if e != nil {
		return nil, e
	}
	directory, e := root.Open(".")
	if e != nil {
		root.Close()
		return nil, e
	}
	device, inode, e := publicationIdentity(directory)
	directory.Close()
	if e != nil {
		root.Close()
		return nil, e
	}
	return &finitePublication{path: canonical, device: device, inode: inode, fs: root, digest: digest}, nil
}
func (p *finitePublication) checkPath() error {
	info, e := os.Lstat(p.path)
	if e != nil {
		return e
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errors.New("bound publication directory was replaced")
	}
	root, e := os.OpenRoot(p.path)
	if e != nil {
		return e
	}
	defer root.Close()
	directory, e := root.Open(".")
	if e != nil {
		return e
	}
	device, inode, e := publicationIdentity(directory)
	directory.Close()
	if e != nil {
		return e
	}
	if device != p.device || inode != p.inode {
		return errors.New("bound publication directory identity changed")
	}
	if p.guard == nil {
		return errors.New("publication guard is not held")
	}
	guardInfo, e := p.fs.Lstat(publicationGuard)
	if e != nil {
		return e
	}
	if !guardInfo.Mode().IsRegular() || guardInfo.Size() != 0 {
		return errors.New("named publication guard changed type/content")
	}
	named, e := p.fs.OpenFile(publicationGuard, os.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0)
	if e != nil {
		return e
	}
	info, e = named.Stat()
	if e != nil {
		named.Close()
		return e
	}
	guardDevice, guardInode, e := publicationIdentity(named)
	named.Close()
	if e != nil {
		return e
	}
	heldDevice, heldInode, e := publicationIdentity(p.guard)
	if e != nil {
		return e
	}
	if info.Size() != 0 || guardDevice != p.guardDevice || guardInode != p.guardInode || heldDevice != p.guardDevice || heldInode != p.guardInode {
		return errors.New("bound publication guard identity changed")
	}
	return nil
}
func (p *finitePublication) lock(first bool) error {
	if first {
		directory, e := p.fs.Open(".")
		if e != nil {
			return e
		}
		entries, e := directory.ReadDir(2)
		directory.Close()
		if e != nil && !errors.Is(e, io.EOF) {
			return e
		}
		for _, entry := range entries {
			if entry.Name() != publicationGuard {
				return errors.New("first compact publication directory is not empty")
			}
		}
	}
	flags := os.O_RDWR | unix.O_NONBLOCK | unix.O_NOFOLLOW
	if first {
		flags |= os.O_CREATE
	}
	file, e := p.fs.OpenFile(publicationGuard, flags, 0600)
	if e != nil {
		return e
	}
	info, e := file.Stat()
	if e != nil || !info.Mode().IsRegular() || info.Size() != 0 {
		file.Close()
		return errors.New("compact publication guard must be an empty regular file")
	}
	if e = unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); e != nil {
		file.Close()
		return errors.New("compact publication directory is already owned")
	}
	p.guard = file
	p.guardDevice, p.guardInode, e = publicationIdentity(file)
	if e != nil {
		return e
	}
	if e = p.checkPath(); e != nil {
		return e
	}
	if first {
		if e = file.Sync(); e != nil {
			return e
		}
		directory, e := p.fs.Open(".")
		if e != nil {
			return e
		}
		e = directory.Sync()
		directory.Close()
		if e != nil {
			return e
		}
	}
	return nil
}
func (p *finitePublication) checkLedger(s *spool) error {
	key, e := publicationLedgerKey(p.digest, publicationGuard)
	if e != nil {
		return e
	}
	var size int64
	e = s.db.QueryRow("SELECT size FROM spool_files WHERE key=?", key).Scan(&size)
	if errors.Is(e, sql.ErrNoRows) {
		return errors.New("compact publication ledger domain is missing")
	}
	if e != nil {
		return e
	}
	if size != 0 {
		return errors.New("invalid compact publication guard charge")
	}
	return nil
}
func (h *host) openRunPublication(envelope contracts.FiniteBundleEnvelope, requested string) (*finitePublication, error) {
	return h.openRunPublicationWithMemoryVersion(envelope, requested, 0)
}
func (h *host) openRunPublicationWithMemoryVersion(envelope contracts.FiniteBundleEnvelope, requested string, version int) (*finitePublication, error) {
	if version != 0 && version != contracts.MemoryDiagnosticsVersion {
		return nil, errors.New("unsupported memory diagnostics version")
	}
	marker, e := readFixedSession(h.spool.fs)
	if e != nil {
		return nil, e
	}
	if requested == "" {
		if marker != nil && marker.PublicationRoot != "" {
			return nil, errors.New("explicit bound compact publication directory required on resume")
		}
		return nil, nil
	}
	if envelope.Bundle.KaggleCPU == nil {
		return nil, errors.New("external compact publication is supported only for provisioned Kaggle CPU sessions")
	}
	publication, e := openPublicationDirectory(h.cfg.Root, requested, envelope.BundleDigest)
	if e != nil {
		return nil, e
	}
	success := false
	defer func() {
		if !success {
			publication.Close()
		}
	}()
	if marker != nil {
		if marker.PublicationRoot != publication.path || marker.PublicationDevice != publication.device || marker.PublicationInode != publication.inode {
			return nil, errors.New("fixed session compact publication directory changed")
		}
		if e = publication.checkLedger(h.spool); e != nil {
			return nil, e
		}
	} else if len(h.active) != 0 || h.inventory.Revision != 0 {
		return nil, errors.New("used session lacks original publication binding")
	}
	if e = publication.lock(marker == nil); e != nil {
		return nil, e
	}
	expected, e := kaggleFixedBindingWithMemoryVersion(envelope, publication, version)
	if e != nil {
		return nil, e
	}
	if marker != nil && *marker != expected {
		return nil, errors.New("fixed session publication/guard binding changed")
	}
	if marker == nil {
		key, _ := publicationLedgerKey(publication.digest, publicationGuard)
		if e = h.spool.record(context.Background(), key, 0, envelope.Bundle.Members[0].Work.Assignment.AssignmentID, false); e != nil {
			return nil, e
		}
	}
	success = true
	return publication, nil
}
func (h *host) openAckPublication(ack contracts.FiniteImportAck) (*finitePublication, error) {
	marker, e := readFixedSession(h.spool.fs)
	if e != nil || marker == nil || marker.PublicationRoot == "" {
		return nil, e
	}
	if marker.BundleID != ack.BundleID || marker.BundleDigest != ack.BundleDigest {
		return nil, errors.New("ACK differs from bound compact publication session")
	}
	publication, e := openPublicationDirectory(h.cfg.Root, marker.PublicationRoot, ack.BundleDigest)
	if e != nil {
		return nil, e
	}
	success := false
	defer func() {
		if !success {
			publication.Close()
		}
	}()
	if publication.device != marker.PublicationDevice || publication.inode != marker.PublicationInode {
		return nil, errors.New("ACK publication root identity changed")
	}
	if e = publication.checkLedger(h.spool); e != nil {
		return nil, e
	}
	if e = publication.lock(false); e != nil {
		return nil, e
	}
	if publication.guardDevice != marker.PublicationGuardDevice || publication.guardInode != marker.PublicationGuardInode {
		return nil, errors.New("ACK publication guard identity changed")
	}
	success = true
	return publication, nil
}
func (h *host) trackPublicationSource(owner, path string, publication *finitePublication) error {
	if publication != nil {
		resolved, e := filepath.EvalSymlinks(path)
		if errors.Is(e, os.ErrNotExist) {
			return nil
		}
		if e != nil {
			return e
		}
		resolved, e = filepath.Abs(resolved)
		if e != nil {
			return e
		}
		relative, e := filepath.Rel(publication.path, resolved)
		if e != nil {
			return e
		}
		if relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
			if e = publication.checkPath(); e != nil {
				return e
			}
			info, e := publication.fs.Lstat(relative)
			if e != nil {
				return e
			}
			if !info.Mode().IsRegular() {
				return errors.New("publication ACK source must be regular")
			}
			key, e := publicationLedgerKey(publication.digest, filepath.ToSlash(relative))
			if e != nil {
				return e
			}
			return h.spool.record(context.Background(), key, info.Size(), owner, false)
		}
	}
	return h.trackManagedSource(owner, path)
}
