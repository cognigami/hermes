package controller

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"hermes/internal/controller/kaggle"
)

func ScenarioManagedTerminalStatusQualifiedErrorDurableAndOptIn(t *testing.T, constructors HTTPConstructors) {
	f := cmNew(t)
	f.correlate.Store(1)
	calls := 0
	setup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
		cfg, err := f.setup(ctx, owner, plan, pinned)
		client := *cfg.Client
		base := client.Transport
		client.Transport = ciRoundTrip(func(request *http.Request) (*http.Response, error) {
			if strings.HasSuffix(request.URL.Path, "/GetKernelSessionStatus") {
				calls++
				return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"status":"ERROR","failureMessage":"https://synthetic.invalid/PRIVATE-CAPABILITY OOM"}`))}, nil
			}
			return base.RoundTrip(request)
		})
		cfg.Client = &client
		return cfg, err
	}
	for _, phase := range []ManagedPhase{ManagedStaged, ManagedRunning, ManagedCollecting} {
		owner, err := cmAdvance(t, f.f.c, f, setup, nil)
		if err != nil || owner.Phase != phase {
			t.Fatal("qualified fixture did not advance", phase, owner.Phase, err)
		}
	}
	status, err := f.f.c.ManagedTerminalStatus(context.Background(), f.owner.ID)
	if err != nil || status.Validate(f.owner.ID) != nil || !status.StatusKnown || status.Status != kaggle.TerminalError || !status.ExecutionTerminal || status.ObservedAt == nil || calls != 1 {
		t.Fatal("qualified ERROR kind was not retained", status, err)
	}
	before, err := f.f.c.ManagedSession(context.Background(), f.owner.ID)
	if err != nil || before.SlotHeld || before.CollectionComplete {
		t.Fatal("terminal status changed more than logical slot state", err)
	}
	legacy := encoded(before)
	for _, forbidden := range []string{"terminal_status", "terminal_observed_at", "collection_page", "PRIVATE-CAPABILITY", "OOM"} {
		if bytes.Contains(legacy, []byte(forbidden)) || bytes.Contains(encoded(status), []byte(forbidden)) {
			t.Fatal("private state or provider failure text escaped its projection")
		}
	}
	if err = f.f.c.Close(); err != nil {
		t.Fatal(err)
	}
	f.f.c, err = Open(f.f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.f.c.Close() })
	reopened, err := f.f.c.ManagedTerminalStatus(context.Background(), f.owner.ID)
	if err != nil || !bytes.Equal(encoded(status), encoded(reopened)) {
		t.Fatal("terminal observation changed on restart", err)
	}
	wire := fcpWire(t, constructors.Plain(f.f.c))
	var got ManagedTerminalStatus
	path := "/v1/managed-sessions/" + f.owner.ID
	if err = wire.operator.Do(context.Background(), "GET", path+"/terminal-status", nil, &got); err != nil || got.Validate(f.owner.ID) != nil || !bytes.Equal(encoded(got), encoded(status)) {
		t.Fatal("opt-in terminal metadata route changed original identity", err)
	}
	var legacyOwner ManagedSession
	if err = wire.operator.Do(context.Background(), "GET", path, nil, &legacyOwner); err != nil || !bytes.Equal(encoded(legacyOwner), legacy) {
		t.Fatal("legacy strict managed response changed", err)
	}
	fcpStatus(t, wire.generatedWorker.Do(context.Background(), "GET", path+"/terminal-status", nil, nil), http.StatusForbidden)
	fcpStatus(t, wire.operator.Do(context.Background(), "POST", path+"/terminal-status", nil, nil), http.StatusMethodNotAllowed)
	after, err := f.f.c.ManagedSession(context.Background(), f.owner.ID)
	if err != nil || after.OperationRevision != before.OperationRevision || calls != 1 {
		t.Fatal("read-only projection advanced owner or contacted provider", err)
	}
}

func TestManagedTerminalLegacyKindRemainsUnknown(t *testing.T) {
	f := cmNew(t)
	tx, err := f.f.c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	owner, err := managedLoad(tx, f.owner.ID)
	if err == nil {
		// Synthetic legacy terminal owner: the historical bool alone contains
		// no ERROR/COMPLETE kind or qualified observation timestamp.
		owner.ExecutionTerminal, owner.SlotHeld = true, false
		err = managedSave(tx, owner)
	}
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		t.Fatal(err)
	}
	status, err := f.f.c.ManagedTerminalStatus(context.Background(), owner.ID)
	if err != nil || status.Validate(owner.ID) != nil || !status.ExecutionTerminal || status.StatusKnown || status.Status != "" || status.ObservedAt != nil {
		t.Fatal("legacy terminal bool invented a failure kind/time", status, err)
	}
}
