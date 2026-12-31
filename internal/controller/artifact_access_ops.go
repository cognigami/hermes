package controller

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"time"

	"hermes/internal/contracts"
)

// ArtifactAccessStage preserves route-specific failure provenance independently
// of the underlying cause. Publication retains its existing error contract.
type ArtifactAccessStage uint8

const (
	ArtifactAssignmentAccess ArtifactAccessStage = iota + 1
	ArtifactDownloadScope
	ArtifactDownloadMetadata
	ArtifactDownloadAdmission
	ArtifactDownloadContent
)

// ArtifactAccessError retains the original cause without exposing owner lookup
// errors through the assignment-required or download-scope refusal wording.
type ArtifactAccessError struct {
	Stage ArtifactAccessStage
	cause error
}

func (e *ArtifactAccessError) Error() string {
	switch e.Stage {
	case ArtifactAssignmentAccess:
		return "assignment required"
	case ArtifactDownloadScope:
		return "artifact not assigned"
	}
	if e.cause != nil {
		return e.cause.Error()
	}
	return "artifact access failed"
}
func (e *ArtifactAccessError) Unwrap() error { return e.cause }

// CheckArtifactAssignment binds an authenticated worker to the original
// assignment owner before method dispatch or publication-size parsing. It
// deliberately retains the existing non-context-bound lookup and makes no
// current-session, execution-eligibility or download-digest check.
func (c *Controller) CheckArtifactAssignment(workerID, assignmentID string) error {
	var owner string
	if err := c.db.QueryRow("SELECT worker FROM assignments WHERE id=?", assignmentID).Scan(&owner); err != nil {
		return &ArtifactAccessError{Stage: ArtifactAssignmentAccess, cause: err}
	}
	if owner != workerID {
		return &ArtifactAccessError{Stage: ArtifactAssignmentAccess}
	}
	return nil
}

// ArtifactDownload owns admitted download content, not publication. The caller
// closes Content after response IO returns, stops its HTTP interruption callback,
// then calls Release. Neither Close nor Release performs the other's job.
type ArtifactDownload struct {
	Content io.ReadSeekCloser
	Name    string
	ModTime time.Time
	Context context.Context
	release func()
}

// Release is idempotent through the existing transfer admission. It does not
// close Content or guarantee successful durable metadata cleanup; failed cleanup
// retains the existing charges and logging behavior.
func (d *ArtifactDownload) Release() { d.release() }

// OpenArtifactDownload checks GET-only preparation/input scope, acquires transfer
// admission and opens seekable content. A nonempty assignmentID must already be
// authorized by CheckArtifactAssignment for the transport-authenticated worker;
// an empty assignmentID is for a trusted operator. No transaction spans content
// IO, and every partial acquisition is cleaned up before returning no handle.
func (c *Controller) OpenArtifactDownload(ctx context.Context, digest, assignmentID string) (*ArtifactDownload, error) {
	if assignmentID != "" {
		if err := c.checkArtifactDownloadScope(ctx, digest, assignmentID); err != nil {
			return nil, err
		}
	}
	transfer, release, err := c.BeginArtifactTransfer(ctx, assignmentID)
	if err != nil {
		return nil, &ArtifactAccessError{Stage: ArtifactDownloadAdmission, cause: err}
	}
	content, err := c.store.Open(digest)
	if err != nil {
		release()
		return nil, &ArtifactAccessError{Stage: ArtifactDownloadContent, cause: err}
	}
	return newArtifactDownload(transfer, release, digest, content)
}

func (c *Controller) checkArtifactDownloadScope(ctx context.Context, digest, assignmentID string) error {
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return &ArtifactAccessError{Stage: ArtifactDownloadMetadata, cause: err}
	}
	defer tx.Rollback()
	var manifest []byte
	err = tx.QueryRow("SELECT manifest FROM assignments WHERE id=?", assignmentID).Scan(&manifest)
	var assignment contracts.Assignment
	if err == nil {
		err = json.Unmarshal(manifest, &assignment)
	}
	var work contracts.Work
	if err == nil {
		work, err = c.work(tx, assignment)
	}
	if err != nil {
		return &ArtifactAccessError{Stage: ArtifactDownloadMetadata, cause: err}
	}
	for _, ref := range work.Package.Preparation {
		if ref.Digest == digest {
			return nil
		}
	}
	for _, unit := range work.Units {
		for _, ref := range unit.Inputs {
			if ref.Digest == digest {
				return nil
			}
		}
	}
	return &ArtifactAccessError{Stage: ArtifactDownloadScope}
}

// The file-only constructor keeps Stat and partial-acquisition cleanup together.
// Store.Open supplies a real *os.File; package tests can exercise Stat/Close
// failure ordering without adding a store hook or exporting storage authority.
type artifactDownloadFile interface {
	io.ReadSeekCloser
	Stat() (os.FileInfo, error)
}

func newArtifactDownload(ctx context.Context, release func(), name string, content artifactDownloadFile) (*ArtifactDownload, error) {
	info, err := content.Stat()
	if err != nil {
		// Preserve the existing treatment: Close failures do not replace the
		// acquisition error, and admission cleanup retains its own logging.
		_ = content.Close()
		release()
		return nil, &ArtifactAccessError{Stage: ArtifactDownloadContent, cause: err}
	}
	return &ArtifactDownload{Content: content, Name: name, ModTime: info.ModTime(), Context: ctx, release: release}, nil
}
