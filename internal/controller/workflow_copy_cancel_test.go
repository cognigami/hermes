package controller

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Mirror the main service's strict leaf rule, not errors.Is on a subtree.
func workflowCopyOnlyCancellation(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		causes := joined.Unwrap()
		if len(causes) == 0 {
			return false
		}
		for _, cause := range causes {
			if !workflowCopyOnlyCancellation(cause) {
				return false
			}
		}
		return true
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		if cause := wrapped.Unwrap(); cause != nil {
			return workflowCopyOnlyCancellation(cause)
		}
	}
	return err == context.Canceled || err == context.DeadlineExceeded
}
func workflowCopyFiles(t *testing.T) (*os.File, *os.File) {
	t.Helper()
	root := t.TempDir()
	source := filepath.Join(root, "source")
	if err := os.WriteFile(source, []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(source)
	if err != nil {
		t.Fatal(err)
	}
	dst, err := os.Create(filepath.Join(root, "copy"))
	if err != nil {
		src.Close()
		t.Fatal(err)
	}
	return src, dst
}
func workflowCopyAssertClosed(t *testing.T, files ...*os.File) {
	t.Helper()
	for _, file := range files {
		if _, err := file.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatal("copy did not finish descriptor ownership", file.Name(), err)
		}
	}
}

func TestWorkflowCopyCancellationClosesOwnedReadAndReturnsPureCancellation(t *testing.T) {
	src, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	dst, err := os.Create(filepath.Join(t.TempDir(), "copy"))
	if err != nil {
		src.Close()
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	copied := make(chan struct{})
	done := make(chan error, 1)
	digest := workflowCopyWriter(func(p []byte) (int, error) { close(copied); return len(p), nil })
	go func() { done <- copyWorkflowFile(ctx, dst, src, 2, digest, false) }()
	if _, err = writer.Write([]byte("a")); err != nil {
		t.Fatal(err)
	}
	<-copied // One byte was read and written; the second read cannot finish.
	cancel()
	select {
	case err = <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("owned close did not join interrupted copy")
	}
	if !workflowCopyOnlyCancellation(err) {
		t.Fatal("intentional owned read interruption produced a fatal sibling", err)
	}
	workflowCopyAssertClosed(t, src, dst)
	body, err := os.ReadFile(dst.Name())
	if err != nil || string(body) != "a" {
		t.Fatal("interruption changed bounded retained bytes", string(body), err)
	}
}
func TestWorkflowCopyOwnsSuccessCloseAndApprovalSync(t *testing.T) {
	src, dst := workflowCopyFiles(t)
	hash := sha256.New()
	if err := copyWorkflowFile(context.Background(), dst, src, 3, hash, true); err != nil {
		t.Fatal("successful copy/sync/close reported a duplicate close", err)
	}
	workflowCopyAssertClosed(t, src, dst)
	expected := sha256.Sum256([]byte("abc"))
	if string(hash.Sum(nil)) != string(expected[:]) {
		t.Fatal("hash boundary changed")
	}
	body, err := os.ReadFile(dst.Name())
	if err != nil || string(body) != "abc" {
		t.Fatal("durable owned copy changed", err)
	}
}
func TestWorkflowCopyCancellationPreservesIndependentDigestFailures(t *testing.T) {
	for _, kind := range []string{"copy-error", "closed-error", "matching-file-error", "joined-sql-error"} {
		t.Run(kind, func(t *testing.T) {
			src, dst := workflowCopyFiles(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var independent error
			switch kind {
			case "copy-error":
				independent = io.ErrUnexpectedEOF
			case "closed-error":
				independent = os.ErrClosed
			case "matching-file-error":
				independent = &os.PathError{Op: "read", Path: src.Name(), Err: os.ErrClosed}
			case "joined-sql-error":
				independent = sql.ErrTxDone
			}
			digest := workflowCopyWriter(func([]byte) (int, error) { cancel(); return 0, errors.Join(ctx.Err(), independent) })
			err := copyWorkflowFile(ctx, dst, src, 3, digest, false)
			if !errors.Is(err, context.Canceled) || !errors.Is(err, independent) || workflowCopyOnlyCancellation(err) {
				t.Fatal("independent digest/copy failure was normalized as owned cancellation", err)
			}
			workflowCopyAssertClosed(t, src, dst)
		})
	}
}
func TestWorkflowCopyMatchingAtomicDigestFailureIsNotOwnedReadFailure(t *testing.T) {
	src, dst := workflowCopyFiles(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	independent := &os.PathError{Op: "read", Path: src.Name(), Err: os.ErrClosed}
	// Even matching filename/op is not proof: this error came from the digest
	// writer, not the source descriptor which the cancellation branch closes.
	digest := workflowCopyWriter(func([]byte) (int, error) { cancel(); return 0, independent })
	err := copyWorkflowFile(ctx, dst, src, 3, digest, false)
	if !errors.Is(err, independent) || workflowCopyOnlyCancellation(err) {
		t.Fatal("atomic digest failure was mistaken for owned FD close", err)
	}
	workflowCopyAssertClosed(t, src, dst)
}
func TestWorkflowCopyIndependentReadOrCloseFailureStaysLoud(t *testing.T) {
	for _, alreadyCanceled := range []bool{false, true} {
		t.Run(map[bool]string{false: "read", true: "close"}[alreadyCanceled], func(t *testing.T) {
			src, dst := workflowCopyFiles(t)
			if err := src.Close(); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if alreadyCanceled {
				cancel()
			}
			err := copyWorkflowFile(ctx, dst, src, 3, nil, false)
			if !errors.Is(err, os.ErrClosed) || workflowCopyOnlyCancellation(err) {
				t.Fatal("preexisting descriptor failure was swallowed", err)
			}
			if alreadyCanceled && !errors.Is(err, context.Canceled) {
				t.Fatal("cancellation fact lost beside independent close failure", err)
			}
			workflowCopyAssertClosed(t, src, dst)
		})
	}
}
