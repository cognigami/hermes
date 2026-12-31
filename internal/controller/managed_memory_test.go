package controller

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
	"hermes/internal/platform"
)

func memoryCollectionFixture(t *testing.T, version int) (*fcFixture, ManagedSession, contracts.FiniteBundleEnvelope, *drProvider) {
	t.Helper()
	f := fcNew(t)
	fcSubmit(t, f.c, "memory-observation", nil)
	owner, envelope := fcPlan(t, f)
	prepared := cfrPrepareWithMemoryVersion(t, f, owner, envelope, version)
	ref := kaggle.Ref{Owner: "synthetic", Slug: "original-" + owner.ID, Version: 7, Private: true}
	owner, err := f.c.managedFinish(context.Background(), prepared.owner, func(current *ManagedSession) error {
		current.Execution = &ref
		current.Phase = ManagedCollecting
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	provider := &drProvider{mcFake()}
	provider.execution = ref
	return f, owner, envelope, provider
}

func memoryDocument(envelope contracts.FiniteBundleEnvelope, sequence int64) contracts.MemoryDiagnostics {
	unavailable := contracts.MemoryDiagnosticValue{State: "unavailable"}
	counter := contracts.MemoryDiagnosticCounter{State: "unavailable"}
	now := time.Now().UTC().Truncate(time.Millisecond)
	doc := contracts.MemoryDiagnostics{SchemaVersion: 1, OwnerID: envelope.Bundle.KaggleCPU.OwnerID, BundleID: envelope.Bundle.BundleID, BundleDigest: envelope.BundleDigest, ExportRevision: envelope.Bundle.ExportRevision, Sequence: sequence, ObservedAt: now, SamplingMode: "boundary_only", ProcessScope: "owned_leader_only", State: "active", Runtime: contracts.MemoryRuntimeDiagnostics{ObservedAt: now, Scope: "unavailable", Ceiling: unavailable, Current: unavailable, OOM: counter, OOMKill: counter}}
	for _, member := range envelope.Bundle.Members {
		doc.Members = append(doc.Members, contracts.MemoryMemberDiagnostics{AssignmentDigest: member.AssignmentDigest, State: "not_started", LifetimePeak: unavailable, PeakSource: "unavailable"})
	}
	return doc
}

func ScenarioManagedMemoryExactCachedProjectionRestartAndEvolution(t *testing.T, constructors HTTPConstructors) {
	f, owner, envelope, _ := memoryCollectionFixture(t, 1)
	before := encoded(owner)
	msDue(t, f.c, owner.ID)
	claim, action, err := f.c.managedClaimOwner(context.Background(), fixedCPUPlannedKind, owner.ID)
	if err != nil || action != "collect" {
		t.Fatal(action, err)
	}
	doc := memoryDocument(envelope, 1)
	peak := int64(123)
	doc.Members[0].State, doc.Members[0].PID, doc.Members[0].StartTicks = "observed", 123, 456
	doc.Members[0].LifetimePeak, doc.Members[0].PeakSource = contracts.MemoryDiagnosticValue{State: "known", Bytes: &peak}, "proc_vm_hwm"
	body := encoded(doc)
	if stored, err := f.c.saveManagedMemoryDiagnostics(context.Background(), claim, envelope, body); !stored || err != nil {
		t.Fatal("exact original snapshot not saved", err)
	}
	if stored, err := f.c.saveManagedMemoryDiagnostics(context.Background(), claim, envelope, body); !stored || err != nil {
		t.Fatal("same sequence/bytes not idempotent", err)
	}
	for _, kind := range []string{"conflict", "older", "foreign", "lost-peak", "new-pid"} {
		next := memoryDocument(envelope, 2)
		switch kind {
		case "conflict":
			next.Sequence = 1
		case "older":
			next.Sequence = 0
		case "foreign":
			next.OwnerID = "foreign"
		case "lost-peak":
		case "new-pid":
			next.Members[0] = doc.Members[0]
			next.Members[0].PID++
		}
		if stored, err := f.c.saveManagedMemoryDiagnostics(context.Background(), claim, envelope, encoded(next)); stored || err != nil {
			t.Fatal("bad optional evolution replaced good prefix", kind, err)
		}
	}
	owner, err = f.c.managedFinish(context.Background(), claim, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.c.Close(); err != nil {
		t.Fatal(err)
	}
	f.c, err = Open(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.c.Close() })
	status, err := f.c.ManagedMemoryStatus(context.Background(), owner.ID)
	if err != nil || status.Validate(owner.ID) != nil || status.Status != "recorded" || status.Document.Sequence != 1 || status.PreparedSourceDigest != owner.PreparedSource.Digest || *status.Terminal.Execution != *owner.Execution {
		t.Fatal("cached original identity/prefix lost", err)
	}
	var manifest []byte
	if err = f.c.db.QueryRow("SELECT manifest FROM managed_sessions WHERE id=?", owner.ID).Scan(&manifest); err != nil || bytes.Contains(manifest, []byte("memory_diagnostics")) || bytes.Contains(before, []byte("memory_diagnostics")) {
		t.Fatal("legacy owner acquired diagnostic fields", err)
	}
	wire := fcpWire(t, constructors.Plain(f.c))
	var got ManagedMemoryStatus
	path := "/v1/managed-sessions/" + owner.ID + "/memory-status"
	if err = wire.operator.Do(context.Background(), "GET", path, nil, &got); err != nil || got.Validate(owner.ID) != nil || !bytes.Equal(encoded(got), encoded(status)) {
		t.Fatal("memory metadata view changed original binding", err)
	}
	fcpStatus(t, wire.generatedWorker.Do(context.Background(), "GET", path, nil, nil), http.StatusForbidden)
	fcpStatus(t, wire.operator.Do(context.Background(), "POST", path, nil, nil), http.StatusMethodNotAllowed)
}

func TestManagedMemoryOptionalFailureDoesNotBlockScientificPage(t *testing.T) {
	for _, failure := range []string{"429", "malformed", "oversize", "close-canceled"} {
		t.Run(failure, func(t *testing.T) {
			f, owner, envelope, provider := memoryCollectionFixture(t, 1)
			entry, _, _ := collectionYieldCandidate(t, provider, envelope.Bundle.Members[0], 1)
			diagnostic := kaggle.OutputEntry{Path: contracts.MemoryDiagnosticsPath}
			if failure == "oversize" {
				size := int64(contracts.MaxMetadataBytes + 1)
				diagnostic.Size = &size
			}
			provider.pages = []mcPage{{page: kaggle.OutputPage{Entries: []kaggle.OutputEntry{diagnostic, entry}, Cursor: "end-scientific-page"}}}
			provider.openHook = func(_ context.Context, name string) (io.ReadCloser, error) {
				if name == contracts.MemoryDiagnosticsPath {
					if failure == "429" {
						return nil, &kaggle.CPUHTTPError{Status: 429, RetryAfter: time.Millisecond}
					}
					if failure == "close-canceled" {
						return &memoryCloseReader{Reader: strings.NewReader(string(encoded(memoryDocument(envelope, 1)))), closeErr: context.Canceled}, nil
					}
					return io.NopCloser(strings.NewReader(`{"arbitrary":"https://synthetic.invalid/PRIVATE-CAPABILITY"}`)), nil
				}
				return io.NopCloser(bytes.NewReader(provider.files[name])), nil
			}
			out, err := collectionYieldStep(t, f.c, owner, provider)
			if failure == "close-canceled" && (!errors.Is(err, context.Canceled) || platform.IsPureCancellation(err)) {
				t.Fatal("independent Close failure lost provenance", err)
			}
			if failure == "429" && !errors.As(err, new(*kaggle.CPUHTTPError)) {
				t.Fatal("provider backoff provenance lost", err)
			}
			if (failure == "malformed" || failure == "oversize") && err != nil {
				t.Fatal("bad optional metadata became scientific failure", err)
			}
			ack, ackErr := f.c.FiniteAcknowledgment(context.Background(), owner.BundleDigest)
			if ackErr != nil || finiteRawCount(ack) != 1 || out.collectionPage != nil || out.Cursor != "end-scientific-page" {
				t.Fatal("optional entry pinned scientific page", err, ackErr)
			}
			var blocks int
			if err = f.c.db.QueryRow("SELECT count(*) FROM managed_collection_blocks WHERE owner_id=?", owner.ID).Scan(&blocks); err != nil || blocks != 0 {
				t.Fatal("optional failure created inaccessible-result authority", err)
			}
		})
	}
}

type memoryCloseReader struct {
	io.Reader
	closeErr error
}

func (r *memoryCloseReader) Close() error { return r.closeErr }

func TestManagedMemoryLegacyNamespaceRejected(t *testing.T) {
	f, owner, envelope, provider := memoryCollectionFixture(t, 0)
	status, err := f.c.ManagedMemoryStatus(context.Background(), owner.ID)
	if err != nil || status.Status != "disabled" || status.Document != nil {
		t.Fatal("legacy source was opted in", err)
	}
	if _, err = f.c.collectManagedPageEntry(context.Background(), owner, provider, envelope, contracts.FiniteImportAck{}, kaggle.OutputEntry{Path: contracts.MemoryDiagnosticsPath}); !errors.Is(err, ErrManagedInvalid) || len(provider.opens) != 0 {
		t.Fatal("legacy source permitted diagnostic output", err)
	}
}
