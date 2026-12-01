package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"golang.org/x/sys/unix"
	"hermes/internal/contracts"
	"io"
	"os"
	"path/filepath"
)

func validateWork(w contracts.Work) error {
	if w.SchemaVersion != 1 {
		return errors.New("unsupported work version")
	}
	if w.Assignment == nil {
		if w.Package != nil || w.Units != nil {
			return errors.New("idle work contains dangling package or units")
		}
		return nil
	}
	if w.Package == nil {
		return errors.New("incomplete work")
	}

	a, p := w.Assignment, w.Package
	if e := a.Validate(); e != nil {
		return e
	}
	if e := p.Validate(); e != nil {
		return e
	}
	digest, e := contracts.Digest(*p)
	if e != nil {
		return e
	}
	if digest != a.PackageDigest {
		return errors.New("package digest mismatch")
	}
	if len(w.Units) != len(a.Units) {
		return errors.New("work unit count mismatch")
	}
	members := map[string]string{}
	for _, u := range p.Units {
		members[u.UnitID] = u.SpecDigest
	}
	for i, u := range w.Units {
		if e = u.Validate(); e != nil {
			return e
		}
		r := a.Units[i]
		if u.UnitID != r.UnitID || u.SpecDigest != r.SpecDigest || members[u.UnitID] != u.SpecDigest || u.Runtime != a.Runtime {
			return errors.New("work unit binding mismatch")
		}
	}
	return nil
}
func (r *runner) stage(ctx context.Context, dir string) error {
	if e := r.reserveInputs(ctx); e != nil {
		return e
	}
	refs := workInputs(r.j.Work)
	if len(refs) == 0 {
		return nil
	}
	input := filepath.Join(dir, "inputs")
	if e := os.MkdirAll(input, 0700); e != nil {
		return e
	}
	seen := map[string]bool{}
	for _, a := range refs {
		if seen[a.Digest] {
			continue
		}
		seen[a.Digest] = true
		if e := ctx.Err(); e != nil {
			return e
		}
		path := filepath.Join(input, a.Digest)
		if r.spool != nil {
			verified, e := r.spool.verifiedCopy(path, a.Size)
			if e != nil {
				return e
			}
			if verified {
				continue
			}
		}
		src, e := r.store.Open(a.Digest)
		if e != nil {
			return e
		}
		info, e := src.Stat()
		if e != nil {
			return errors.Join(e, src.Close())
		}
		if !info.Mode().IsRegular() || info.Size() != a.Size {
			return errors.Join(errors.New("cached immutable input size changed"), src.Close())
		}
		dst, e := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|unix.O_NOFOLLOW, 0600)
		if e != nil {
			return errors.Join(e, src.Close())
		}
		hash := sha256.New()
		_, e = io.CopyN(io.MultiWriter(dst, hash), src, a.Size)
		if e == nil && hex.EncodeToString(hash.Sum(nil)) != a.Digest {
			e = errors.New("private input copy digest mismatch")
		}
		if e == nil {
			e = dst.Sync()
		}
		e = errors.Join(e, src.Close(), dst.Close())
		if e != nil {
			return e
		}
		if e = r.verifyCopy(ctx, path, a.Size); e != nil {
			return e
		}
	}
	return nil
}
