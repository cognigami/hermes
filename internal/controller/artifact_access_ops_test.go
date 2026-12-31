package controller

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
)

func artifactDownloadFixture(t *testing.T) (*Controller, contracts.Assignment, []contracts.Artifact) {
	t.Helper()
	c, _ := ingressFixture(t)
	seedFixtureInventory(t, c)
	if ingressCount(t, c, "worker_spool_accounts") != 0 {
		t.Fatal("zero-revision fixture unexpectedly persisted a spool account")
	}
	var registration contracts.WorkerRegistration
	var manifest []byte
	if err := c.db.QueryRow("SELECT manifest FROM host_observations WHERE host_id='local'").Scan(&manifest); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(manifest, &registration); err != nil {
		t.Fatal(err)
	}
	var refs []contracts.Artifact
	for _, data := range []string{"preparation", "input"} {
		ref := contracts.Artifact{Digest: contracts.Hash([]byte(data)), Size: int64(len(data)), MediaType: "application/octet-stream"}
		if err := c.PublishArtifact(context.Background(), ref.Digest, ref.Size, "", strings.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		refs = append(refs, ref)
	}
	submission := oneSubmission("artifact-access")
	submission.Packages[0].Preparation = refs[:1]
	submission.Units[0].Inputs = refs[1:]
	if _, err := c.Submit(context.Background(), submission); err != nil {
		t.Fatal(err)
	}
	outcome, err := c.Poll(context.Background(), contracts.PollRequest{SchemaVersion: 1, RequestID: "artifact-access-poll", WorkerID: registration.WorkerID, SessionID: registration.SessionID, SpoolRevision: 1, InventoryRevision: 1})
	if err != nil {
		t.Fatal(err)
	}
	var work contracts.Work
	if err = json.Unmarshal(outcome, &work); err != nil || work.Assignment == nil {
		t.Fatal("fixture did not issue actual work", err)
	}
	if ingressCount(t, c, "worker_spool_accounts") != 1 {
		t.Fatal("issued poll did not persist its spool account")
	}
	return c, *work.Assignment, refs
}

func requireArtifactStage(t *testing.T, err error, stage ArtifactAccessStage, cause error) *ArtifactAccessError {
	t.Helper()
	var access *ArtifactAccessError
	if !errors.As(err, &access) || access.Stage != stage || cause != nil && !errors.Is(err, cause) {
		t.Fatalf("wrong artifact failure stage/cause: stage=%v cause=%v err=%v", stage, cause, err)
	}
	return access
}

func TestArtifactAssignmentAndDownloadScope(t *testing.T) {
	c, assignment, refs := artifactDownloadFixture(t)
	if err := c.CheckArtifactAssignment(assignment.WorkerID, assignment.AssignmentID); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ worker, assignment string }{{"foreign", assignment.AssignmentID}, {assignment.WorkerID, "missing"}, {assignment.WorkerID, ""}} {
		err := c.CheckArtifactAssignment(tc.worker, tc.assignment)
		access := requireArtifactStage(t, err, ArtifactAssignmentAccess, nil)
		if access.Error() != "assignment required" {
			t.Fatal("owner failure disclosed its cause", err)
		}
		if tc.assignment != assignment.AssignmentID && !errors.Is(err, sql.ErrNoRows) {
			t.Fatal("missing original assignment cause lost", err)
		}
	}
	for i, ref := range refs {
		download, err := c.OpenArtifactDownload(context.Background(), ref.Digest, assignment.AssignmentID)
		if err != nil {
			t.Fatal("assigned preparation/input refused", err)
		}
		defer download.Release()
		defer download.Content.Close()
		data, err := io.ReadAll(download.Content)
		if err != nil || string(data) != []string{"preparation", "input"}[i] || download.Name != ref.Digest || download.ModTime.IsZero() || download.Context.Err() != nil {
			t.Fatal("download content/metadata changed", string(data), err)
		}
		if _, err = download.Content.Seek(0, io.SeekStart); err != nil {
			t.Fatal("content is not seekable", err)
		}
		if err = download.Content.Close(); err != nil {
			t.Fatal(err)
		}
		if ingressCount(t, c, "ingress_transfers") != 1 {
			t.Fatal("content Close released admission")
		}
		download.Release()
		download.Release()
		if ingressCount(t, c, "ingress_transfers") != 0 || len(c.transferSlots) != 0 {
			t.Fatal("download admission leaked or repeated release changed slots")
		}
	}
	c.store.TestObserveOpen = func(string) { t.Error("refused digest reached content acquisition") }
	defer func() { c.store.TestObserveOpen = nil }()
	download, err := c.OpenArtifactDownload(context.Background(), contracts.Hash([]byte("unassigned")), assignment.AssignmentID)
	if download != nil || requireArtifactStage(t, err, ArtifactDownloadScope, nil).Error() != "artifact not assigned" || ingressCount(t, c, "ingress_transfers") != 0 {
		t.Fatal("unassigned GET acquired content/admission", err)
	}
	// A missing assignment's metadata failure is not a scope denial, despite
	// sharing sql.ErrNoRows with the pre-dispatch owner lookup above.
	_, err = c.OpenArtifactDownload(context.Background(), refs[0].Digest, "missing")
	requireArtifactStage(t, err, ArtifactDownloadMetadata, sql.ErrNoRows)
}

func TestArtifactNewOutputPublicationIsNotDownloadScope(t *testing.T) {
	c, assignment, _ := artifactDownloadFixture(t)
	data := []byte("new worker output, not an assigned input")
	digest := contracts.Hash(data)
	if err := c.CheckArtifactAssignment(assignment.WorkerID, assignment.AssignmentID); err != nil {
		t.Fatal(err)
	}
	if err := c.PublishArtifact(context.Background(), digest, int64(len(data)), assignment.AssignmentID, bytes.NewReader(data)); err != nil {
		t.Fatal("GET scope was imposed on new output PUT", err)
	}
	var received int64
	if err := c.db.QueryRow("SELECT bytes FROM assignment_output WHERE assignment_id=?", assignment.AssignmentID).Scan(&received); err != nil || received != int64(len(data)) || ingressCount(t, c, "assignment_output_blobs") != 1 {
		t.Fatal("new output accounting changed", received, err)
	}
	if download, err := c.OpenArtifactDownload(context.Background(), digest, assignment.AssignmentID); download != nil {
		download.Content.Close()
		download.Release()
		t.Fatal("output publication granted worker GET scope")
	} else {
		requireArtifactStage(t, err, ArtifactDownloadScope, nil)
	}
	// Operator callers pass no assignment and retain unrestricted catalog access.
	download, err := c.OpenArtifactDownload(context.Background(), digest, "")
	if err != nil {
		t.Fatal("operator download refused", err)
	}
	defer download.Release()
	defer download.Content.Close()
	got, err := io.ReadAll(download.Content)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatal("operator content changed", err)
	}
}

func denyArtifactRelease(t *testing.T, c *Controller) {
	t.Helper()
	if _, err := c.db.Exec("CREATE TRIGGER artifact_release_failure BEFORE DELETE ON ingress_transfers BEGIN SELECT RAISE(ABORT,'synthetic artifact release failure'); END"); err != nil {
		t.Fatal(err)
	}
}

func TestArtifactDownloadOpenFailureCleansPartialAdmission(t *testing.T) {
	for _, releaseFails := range []bool{false, true} {
		t.Run(map[bool]string{false: "released", true: "retained"}[releaseFails], func(t *testing.T) {
			c, _ := ingressFixture(t)
			if releaseFails {
				denyArtifactRelease(t, c)
			}
			download, err := c.OpenArtifactDownload(context.Background(), contracts.Hash([]byte("missing content")), "")
			if download != nil {
				download.Content.Close()
				download.Release()
				t.Fatal("failed Open returned an owned handle")
			}
			requireArtifactStage(t, err, ArtifactDownloadContent, os.ErrNotExist)
			want := 0
			if releaseFails {
				want = 1
			}
			if ingressCount(t, c, "ingress_transfers") != want || len(c.transferSlots) != 0 {
				t.Fatal("partial acquisition cleanup lost its release policy")
			}
		})
	}
}

func TestArtifactDownloadFailedReleaseRetainsChargeAndDoesNotRetry(t *testing.T) {
	c, _ := ingressFixture(t)
	data := []byte("retained download hold")
	digest := contracts.Hash(data)
	if err := c.PublishArtifact(context.Background(), digest, int64(len(data)), "", bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	download, err := c.OpenArtifactDownload(context.Background(), digest, "")
	if err != nil {
		t.Fatal(err)
	}
	defer download.Release()
	defer download.Content.Close()
	denyArtifactRelease(t, c)
	if err = download.Content.Close(); err != nil {
		t.Fatal(err)
	}
	download.Release()
	_, held := ingressState(t, c)
	if ingressCount(t, c, "ingress_transfers") != 1 || len(c.transferSlots) != 0 || held != c.cfg.ResourcePolicy.TransferReservation {
		t.Fatal("failed metadata release erased durable reservation", held)
	}
	if _, err = c.db.Exec("DROP TRIGGER artifact_release_failure"); err != nil {
		t.Fatal(err)
	}
	download.Release()
	if ingressCount(t, c, "ingress_transfers") != 1 {
		t.Fatal("repeated Release retried a failed original cleanup")
	}
	_, release, err := c.BeginArtifactTransfer(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if unexpected, err := c.OpenArtifactDownload(context.Background(), digest, ""); unexpected != nil {
		unexpected.Content.Close()
		unexpected.Release()
		t.Fatal("retained SQL hold stopped counting against admission")
	} else {
		requireArtifactStage(t, err, ArtifactDownloadAdmission, ErrControllerCapacity)
	}
}

type artifactTestFile struct {
	*bytes.Reader
	info     os.FileInfo
	statErr  error
	closeErr error
	onClose  func()
	closed   int
}

func (f *artifactTestFile) Stat() (os.FileInfo, error) { return f.info, f.statErr }
func (f *artifactTestFile) Close() error {
	f.closed++
	f.onClose()
	return f.closeErr
}

func TestArtifactDownloadConstructorCloseThenRelease(t *testing.T) {
	for _, statFails := range []bool{false, true} {
		t.Run(map[bool]string{false: "success", true: "stat-failure"}[statFails], func(t *testing.T) {
			c, _ := ingressFixture(t)
			ctx, release, err := c.BeginArtifactTransfer(context.Background(), "")
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			info, err := os.Stat(c.cfg.Root)
			if err != nil {
				t.Fatal(err)
			}
			var order []string
			closeErr := errors.New("independent content close failure")
			file := &artifactTestFile{Reader: bytes.NewReader([]byte("content")), info: info, closeErr: closeErr, onClose: func() {
				order = append(order, "close")
				if ingressCount(t, c, "ingress_transfers") != 1 {
					t.Error("admission released before content Close returned")
				}
			}}
			statErr := errors.New("synthetic Stat failure")
			if statFails {
				file.statErr = statErr
			}
			download, err := newArtifactDownload(ctx, func() { order = append(order, "release"); release() }, "digest", file)
			if statFails {
				if download != nil || errors.Is(err, closeErr) {
					t.Fatal("Stat failure returned content or changed Close-error policy", err)
				}
				requireArtifactStage(t, err, ArtifactDownloadContent, statErr)
			} else {
				if err != nil || len(order) != 0 || download.Content != file || download.ModTime != info.ModTime() || download.Context != ctx || download.Name != "digest" {
					t.Fatal("constructor did not transfer separate content/admission ownership", err)
				}
				if err = download.Content.Close(); err != closeErr {
					t.Fatal("content Close cause changed", err)
				}
				// HTTP owns this middle responsibility; Release does not invoke it.
				order = append(order, "stop-http")
				download.Release()
			}
			want := []string{"close", "release"}
			if !statFails {
				want = []string{"close", "stop-http", "release"}
			}
			if !reflect.DeepEqual(order, want) || file.closed != 1 || ingressCount(t, c, "ingress_transfers") != 0 {
				t.Fatal("content Close/release ordering changed", order, file.closed)
			}
		})
	}
}

func TestArtifactDownloadCancellationAndAuthorityJoin(t *testing.T) {
	for _, authority := range []bool{false, true} {
		t.Run(map[bool]string{false: "caller", true: "authority"}[authority], func(t *testing.T) {
			c, cfg := ingressFixture(t)
			data := []byte("synthetic cancellation content")
			digest := contracts.Hash(data)
			if err := c.PublishArtifact(context.Background(), digest, int64(len(data)), "", bytes.NewReader(data)); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			download, err := c.OpenArtifactDownload(ctx, digest, "")
			if err != nil {
				t.Fatal(err)
			}
			defer download.Release()
			defer download.Content.Close()
			closed := make(chan error, 1)
			if authority {
				go func() { closed <- c.Close() }()
			} else {
				cancel()
			}
			ingressWait(t, download.Context.Done())
			if err = download.Content.Close(); err != nil {
				t.Fatal(err)
			}
			if authority {
				select {
				case err = <-closed:
					t.Fatal("authority released before admission Release", err)
				default:
				}
			}
			download.Release()
			download.Release()
			if authority {
				select {
				case err = <-closed:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("authority did not join released download")
				}
				c = ingressOpen(t, cfg)
			}
			if ingressCount(t, c, "ingress_transfers") != 0 {
				t.Fatal("canceled transfer retained a live hold after cleanup/reopen")
			}
			cancel()
			_, err = c.OpenArtifactDownload(ctx, digest, "")
			requireArtifactStage(t, err, ArtifactDownloadAdmission, context.Canceled)
			_, err = c.OpenArtifactDownload(ctx, digest, "original-assignment")
			requireArtifactStage(t, err, ArtifactDownloadMetadata, context.Canceled)
		})
	}
}
