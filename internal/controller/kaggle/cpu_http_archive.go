package kaggle

import (
	"context"
	"errors"
	"io"
	"math"
)

// OpenOutputArchive reads one original exact-version notebook output archive.
// The caller must validate the original managed owner/source/bundle binding;
// KnownExecution freezes that already verified execution, not a latest lookup.
// This method does not list, extract, import, retry or change provider state.
func (p *CPUHTTP) OpenOutputArchive(ctx context.Context, ref Ref, maxCompressedBytes int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := p.checkRef(ref); err != nil {
		return nil, err
	}
	if p.cfg.KnownExecution == nil || *p.cfg.KnownExecution != ref {
		return nil, errors.New("original exact archive execution required")
	}
	if maxCompressedBytes <= 0 || maxCompressedBytes >= math.MaxInt64 {
		return nil, errors.New("explicit representable archive byte bound required")
	}
	// Absent filePath selects the full archive. It must not relax the ordinary
	// per-file method's logical-path/publication-prefix checks.
	request := struct {
		OwnerSlug     string `json:"ownerSlug"`
		KernelSlug    string `json:"kernelSlug"`
		VersionNumber int64  `json:"versionNumber"`
	}{ref.Owner, ref.Slug, ref.Version}
	return p.openOutputDownload(ctx, request, maxCompressedBytes, true, false)
}
