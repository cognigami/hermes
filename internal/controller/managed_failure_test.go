package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"hermes/internal/controller/kaggle"
)

func ScenarioManagedFailureReasonSafeDurableAndSeparateView(t *testing.T, constructors HTTPConstructors) {
	for _, tc := range []struct {
		name, message string
		want          kaggle.NotebookFailureReason
	}{
		{"memory", "Your notebook tried to allocate more memory than is available.", kaggle.NotebookFailureReportedMemory},
		{"unknown-secret", "https://synthetic.invalid/PRIVATE-CAPABILITY?token=SECRET OOM", kaggle.NotebookFailureUnspecified},
		{"oversize", strings.Repeat("x", 4097), kaggle.NotebookFailureUnspecified},
		{"empty", "", kaggle.NotebookFailureUnspecified},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := cmNew(t)
			f.correlate.Store(1)
			setup := func(ctx context.Context, owner ManagedSession, plan kaggle.StagePlan, pinned *kaggle.PreparedSource) (kaggle.CPUHTTPConfig, error) {
				cfg, err := f.setup(ctx, owner, plan, pinned)
				client := *cfg.Client
				base := client.Transport
				client.Transport = ciRoundTrip(func(r *http.Request) (*http.Response, error) {
					if strings.HasSuffix(r.URL.Path, "/GetKernelSessionStatus") {
						body, _ := json.Marshal(map[string]string{"status": "ERROR", "failureMessage": tc.message})
						return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(bytes.NewReader(body))}, nil
					}
					return base.RoundTrip(r)
				})
				cfg.Client = &client
				return cfg, err
			}
			for range 3 {
				if _, err := cmAdvance(t, f.f.c, f, setup, nil); err != nil {
					t.Fatal(err)
				}
			}
			status, err := f.f.c.ManagedFailureStatus(context.Background(), f.owner.ID)
			if err != nil || status.Validate(f.owner.ID) != nil || !status.ReasonRecorded || status.Reason != tc.want || status.Summary != tc.want.Summary() {
				t.Fatal("safe qualified notebook reason was not retained", err)
			}
			var reason string
			var manifest []byte
			if err = f.f.c.db.QueryRow("SELECT notebook_failure_reason,manifest FROM managed_sessions WHERE id=?", f.owner.ID).Scan(&reason, &manifest); err != nil || reason != string(tc.want) {
				t.Fatal("failure record did not contain only the safe enum", err)
			}
			for _, body := range [][]byte{manifest, encoded(status)} {
				if bytes.Contains(body, []byte("PRIVATE-CAPABILITY")) || bytes.Contains(body, []byte("SECRET")) || len(tc.message) != 0 && bytes.Contains(body, []byte(tc.message)) {
					t.Fatal("arbitrary provider reason escaped into retained metadata or public projection")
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
			reopened, err := f.f.c.ManagedFailureStatus(context.Background(), f.owner.ID)
			if err != nil || !bytes.Equal(encoded(reopened), encoded(status)) {
				t.Fatal("failure reason changed after restart", err)
			}
			wire := fcpWire(t, constructors.Plain(f.f.c))
			path := "/v1/managed-sessions/" + f.owner.ID
			var got ManagedFailureStatus
			if err = wire.operator.Do(context.Background(), "GET", path+"/failure-status", nil, &got); err != nil || got.Validate(f.owner.ID) != nil || !bytes.Equal(encoded(got), encoded(status)) {
				t.Fatal("failure view lost exact original identity", err)
			}
			var legacy ManagedSession
			if err = wire.operator.Do(context.Background(), "GET", path, nil, &legacy); err != nil || !bytes.Equal(encoded(legacy), manifest) {
				t.Fatal("legacy owner response acquired diagnostic fields", err)
			}
			var terminal ManagedTerminalStatus
			if err = wire.operator.Do(context.Background(), "GET", path+"/terminal-status", nil, &terminal); err != nil || terminal.Validate(f.owner.ID) != nil || bytes.Contains(encoded(terminal), []byte("reason")) {
				t.Fatal("existing strict terminal projection changed", err)
			}
			fcpStatus(t, wire.generatedWorker.Do(context.Background(), "GET", path+"/failure-status", nil, nil), http.StatusForbidden)
			fcpStatus(t, wire.operator.Do(context.Background(), "POST", path+"/failure-status", nil, nil), http.StatusMethodNotAllowed)
		})
	}
}

func TestManagedFailureLegacyReasonUnavailable(t *testing.T) {
	f := cmNew(t)
	status, err := f.f.c.ManagedFailureStatus(context.Background(), f.owner.ID)
	if err != nil || status.Validate(f.owner.ID) != nil || status.ReasonRecorded || status.Reason != "" || status.Summary != notebookReasonUnavailable {
		t.Fatal("legacy/nonterminal state invented a provider reason", err)
	}
}
