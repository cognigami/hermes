package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hermes/internal/contracts"
	"io"
	"os"
)

// One input acquisition attempt, shared by finite and connected runners on this
// host. No SQL/admission/index lock spans file verification or source IO. Retry
// waits occur outside this guard; a canceled waiter never enters its callback.
func (r *runner) inputCacheOnce(ctx context.Context, ref contracts.Artifact, acquire func() error) error {
	if r.spool == nil {
		return acquire()
	}
	select {
	case r.spool.inputIO <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-r.spool.inputIO }()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.reserveInputs(ctx); err != nil {
		return err
	}
	verified, err := r.spool.Verified(ref.Digest, ref.Size)
	if err != nil {
		return err
	}
	if verified {
		return nil
	}
	// Interrupted publication may have synced canonical bytes before the verified
	// index commit. Verify those bytes here, once at the acquisition boundary;
	// corruption is loud, never permission to GET/overwrite another copy.
	file, err := r.store.Open(ref.Digest)
	if err == nil {
		info, statErr := file.Stat()
		if statErr != nil {
			return errors.Join(statErr, file.Close())
		}
		if !info.Mode().IsRegular() || info.Size() != ref.Size {
			return errors.Join(errors.New("unverified canonical input size differs"), file.Close())
		}
		hash := sha256.New()
		n, readErr := io.Copy(hash, io.LimitReader(finiteContextReader{ctx, file}, ref.Size))
		closeErr := file.Close()
		if closeErr != nil {
			return errors.Join(readErr, closeErr)
		}
		if readErr != nil {
			return readErr
		}
		if n != ref.Size || hex.EncodeToString(hash.Sum(nil)) != ref.Digest {
			return errors.New("unverified canonical input digest differs")
		}
		return r.spool.record(ctx, "blob/"+ref.Digest, ref.Size, r.j.Work.Assignment.AssignmentID, true)
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return acquire()
}
