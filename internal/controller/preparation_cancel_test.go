package controller

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"hermes/internal/contracts"
	"hermes/internal/controller/kaggle"
)

const cancelSyntheticURL = "https://www.googleapis.com/upload/storage/v1/b/synthetic/o?upload_id=PRIVATE-CAPABILITY&x=%2F"

type cancelRoundTrip func(*http.Request) (*http.Response, error)

func (f cancelRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type cancelBody struct{ readErr, closeErr error }

func (b cancelBody) Read([]byte) (int, error) {
	if b.readErr != nil {
		return 0, b.readErr
	}
	return 0, io.EOF
}
func (b cancelBody) Close() error { return b.closeErr }

func cancelFixture(t *testing.T) (*fcFixture, ManagedSession, contracts.PreparationCancelRequest) {
	t.Helper()
	f, owner, release := cpuCheckpointFixture(t)
	state := cpuCheckpointPrepare(t, f, owner)
	state.Uploads[0].Started = true
	var err error
	state, err = f.c.saveManagedCPUInput(context.Background(), owner, state)
	if err != nil {
		t.Fatal(err)
	}
	state.Uploads[0].Token, state.Uploads[0].CreateURL = "PRIVATE-TOKEN", cancelSyntheticURL
	if _, err = f.c.saveManagedCPUInput(context.Background(), owner, state); err != nil {
		t.Fatal(err)
	}
	release()
	cancelAlterOwner(t, f.c, owner.ID, func(o *ManagedSession) { o.ActiveInstance = "" })
	index := 0
	request := contracts.PreparationCancelRequest{SchemaVersion: 1, RequestID: "cancel-original", OwnerID: owner.ID, UploadIndex: &index, ExpectedOrigin: "https://www.googleapis.com", Reason: "explicit synthetic cancellation"}
	request.ExpectedInspectionToken = cancelToken(t, f.c, owner.ID)
	return f, owner, request
}

func cancelAlterOwner(t *testing.T, c *Controller, id string, change func(*ManagedSession)) {
	t.Helper()
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	o, err := managedLoad(tx, id)
	if err != nil {
		t.Fatal(err)
	}
	change(&o)
	if err = managedSave(tx, o); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func cancelToken(t *testing.T, c *Controller, id string) string {
	t.Helper()
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	s, err := readPreparationSnapshot(tx, id)
	if err != nil {
		t.Fatal(err)
	}
	if !s.view.CanRetire {
		t.Fatalf("synthetic owner lacks no-submit proof: %s", s.view.Blocker)
	}
	return s.view.InspectionToken
}

func cancelClient(status int, calls *int) *http.Client {
	return &http.Client{Transport: cancelRoundTrip(func(r *http.Request) (*http.Response, error) {
		*calls++
		return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("private provider body")), Request: r}, nil
	})}
}

func cancelPrivateState(t *testing.T, c *Controller, id string) []byte {
	t.Helper()
	var manifest, checkpoint []byte
	if err := c.db.QueryRow("SELECT manifest,input_stage FROM managed_sessions WHERE id=?", id).Scan(&manifest, &checkpoint); err != nil {
		t.Fatal(err)
	}
	// Assignment/member/resource and acceptance counts/bytes are separately stable
	// under the offline operation; managed metadata must remain byte-for-byte exact.
	return append(append(append([]byte(nil), manifest...), '\n'), checkpoint...)
}

func cancelTable(t *testing.T, c *Controller, table string) []byte {
	t.Helper()
	rows, err := c.db.Query("SELECT * FROM " + table + " ORDER BY rowid")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var records [][]any
	for rows.Next() {
		record := make([]any, len(columns))
		pointers := make([]any, len(columns))
		for i := range record {
			pointers[i] = &record[i]
		}
		if err = rows.Scan(pointers...); err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	return encoded(records)
}

func TestPreparationCancelOriginalExactReceiptAndStatePreservation(t *testing.T) {
	f, owner, request := cancelFixture(t)
	before := cancelPrivateState(t, f.c, owner.ID)
	tables := []string{"acceptances", "assignments", "allocation_reservations", "finite_members", "terminal_evidence", "unit_attempts", "assignment_unit_charges", "finite_exports", "owners", "members", "artifacts"}
	beforeTables := make(map[string][]byte)
	for _, table := range tables {
		beforeTables[table] = cancelTable(t, f.c, table)
	}
	calls := 0
	client := &http.Client{Transport: cancelRoundTrip(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Method != http.MethodDelete || r.URL.String() != cancelSyntheticURL || r.Body != nil || len(r.Header) != 0 {
			t.Fatal("DELETE differed from exact original unauthenticated capability request")
		}
		deadline, ok := r.Context().Deadline()
		if !ok || time.Until(deadline) > 30*time.Second || time.Until(deadline) < 25*time.Second {
			t.Fatal("missing fixed finite operation bound")
		}
		var stored []byte
		if err := f.c.db.QueryRow("SELECT outcome FROM requests WHERE principal=?", preparationCancelPrincipal(owner.ID, 0)).Scan(&stored); err != nil {
			t.Fatal("effect preceded durable intent", err)
		}
		var intent contracts.PreparationCancelResult
		if err := contracts.Decode(bytes.NewReader(stored), &intent); err != nil || intent.State != "intent" {
			t.Fatal("effect lacks intent", err)
		}
		return &http.Response{StatusCode: 499, Header: make(http.Header), Body: cancelBody{}, Request: r}, nil
	})}
	got, err := f.c.cancelPreparationUpload(context.Background(), request, client)
	if err != nil || got.State != "acknowledged" || !got.CancellationAcknowledged || got.RemoteEffectUncertain || got.HTTPStatus != 499 || got.UploadDigest == "" {
		t.Fatal(got, err)
	}
	if !bytes.Equal(before, cancelPrivateState(t, f.c, owner.ID)) {
		t.Fatal("cancellation altered original checkpoint or owner")
	}
	for table, body := range beforeTables {
		if !bytes.Equal(body, cancelTable(t, f.c, table)) {
			t.Fatal("cancellation altered", table)
		}
	}
	replay, err := f.c.cancelPreparationUpload(context.Background(), request, client)
	if err != nil || !reflect.DeepEqual(got, replay) || calls != 1 {
		t.Fatal("receipt replay resent or drifted", replay, err, calls)
	}
	changed := request
	changed.Reason = "different approval"
	if rejected, err := f.c.cancelPreparationUpload(context.Background(), changed, client); err == nil || rejected != (contracts.PreparationCancelResult{}) {
		t.Fatal("changed request accepted or emitted receipt", rejected, err)
	}
	changed = request
	changed.RequestID = "new-id-cannot-retry"
	if rejected, err := f.c.cancelPreparationUpload(context.Background(), changed, client); err == nil || calls != 1 || rejected != (contracts.PreparationCancelResult{}) {
		t.Fatal("new ID repeated original upload cancellation or emitted receipt", rejected, err)
	}
	cancelAlterOwner(t, f.c, owner.ID, func(o *ManagedSession) { o.Phase = ManagedClosed })
	if replay, err = f.c.cancelPreparationUpload(context.Background(), request, client); err != nil || !reflect.DeepEqual(got, replay) || calls != 1 {
		t.Fatal("later phase invalidated retained receipt", err)
	}
	if strings.Contains(string(encoded(got)), "PRIVATE") {
		t.Fatal("capability escaped result")
	}
}

func TestPreparationCancelUncertaintyAndSafeErrors(t *testing.T) {
	sentinel := errors.New("PRIVATE-CAPABILITY-ERROR")
	for _, name := range []string{"499", "404", "429", "500", "redirect", "network", "timeout", "read", "close", "read-close", "cancel", "oversize"} {
		t.Run(name, func(t *testing.T) {
			f, _, r := cancelFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			calls := 0
			client := &http.Client{Transport: cancelRoundTrip(func(req *http.Request) (*http.Response, error) {
				calls++
				status := 499
				var body io.ReadCloser = cancelBody{}
				switch name {
				case "404":
					status = 404
				case "429":
					status = 429
				case "500":
					status = 500
				case "redirect":
					status = 307
				case "network":
					return nil, &url.Error{Op: "Delete", URL: cancelSyntheticURL, Err: sentinel}
				case "timeout":
					return nil, context.DeadlineExceeded
				case "read":
					body = cancelBody{readErr: sentinel}
				case "close":
					body = cancelBody{closeErr: sentinel}
				case "read-close":
					body = cancelBody{readErr: sentinel, closeErr: sentinel}
				case "cancel":
					cancel()
				case "oversize":
					body = io.NopCloser(strings.NewReader(strings.Repeat("x", (64<<10)+1)))
				}
				return &http.Response{StatusCode: status, Header: http.Header{"Location": []string{"https://storage.googleapis.com/new-private-target"}}, Body: body, Request: req}, nil
			})}
			got, err := f.c.cancelPreparationUpload(ctx, r, client)
			if name == "499" {
				if err != nil || !got.CancellationAcknowledged || got.RemoteEffectUncertain {
					t.Fatal(got, err)
				}
			} else if err == nil || got.State != "uncertain" || got.CancellationAcknowledged || !got.RemoteEffectUncertain {
				t.Fatal("ambiguous result acknowledged", got, err)
			}
			if err != nil && strings.Contains(err.Error(), "PRIVATE") {
				t.Fatal("private error leaked")
			}
			if name == "network" && !errors.Is(err, sentinel) {
				t.Fatal("safe wrapper dropped cause")
			}
			replayed, replayErr := f.c.cancelPreparationUpload(context.Background(), r, client)
			if (replayErr == nil) != (name == "499") || !reflect.DeepEqual(got, replayed) || calls != 1 {
				t.Fatal("uncertainty receipt not retained", replayed, replayErr, calls)
			}
		})
	}
}

func TestPreparationCancelCommitFaultOnceOnly(t *testing.T) {
	for _, boundary := range []string{"intent-before", "intent-after", "finish-before", "finish-after"} {
		t.Run(boundary, func(t *testing.T) {
			f, _, r := cancelFixture(t)
			calls := 0
			client := cancelClient(499, &calls)
			fault := errors.New("synthetic metadata interruption")
			f.c.testCommitBoundary = func(op string, after bool) error {
				if op == "preparation-upload-cancel-intent" && strings.HasPrefix(boundary, "intent") && after == strings.HasSuffix(boundary, "after") {
					return fault
				}
				if op == "preparation-upload-cancel-finish" && strings.HasPrefix(boundary, "finish") && after == strings.HasSuffix(boundary, "after") {
					return fault
				}
				return nil
			}
			_, err := f.c.cancelPreparationUpload(context.Background(), r, client)
			if !errors.Is(err, fault) {
				t.Fatal("metadata fault concealed", err)
			}
			f.c.testCommitBoundary = nil
			// Closing and reopening the real SQLite root exercises retained intent,
			// including the window after the DELETE but before outcome commit.
			if err = f.c.Close(); err != nil {
				t.Fatal(err)
			}
			got, err := cancelPreparationUpload(context.Background(), f.cfg.Root, r, client)
			if (err != nil) != (got.State == "uncertain") {
				t.Fatal("uncertainty exit semantics differ from retained state", got, err)
			}
			switch boundary {
			case "intent-before":
				if calls != 1 || !got.CancellationAcknowledged {
					t.Fatal("rolled-back intent did not remain unused", got, calls)
				}
			case "intent-after":
				if calls != 0 || got.State != "uncertain" {
					t.Fatal("lost intent reply resent effect", got, calls)
				}
			case "finish-before":
				if calls != 1 || got.State != "uncertain" {
					t.Fatal("lost outcome repeated effect", got, calls)
				}
			case "finish-after":
				if calls != 1 || !got.CancellationAcknowledged {
					t.Fatal("lost outcome reply not replayed", got, calls)
				}
			}
		})
	}
}

func TestPreparationCancelRejectsBeforeIntentOrNetwork(t *testing.T) {
	for _, kind := range []string{"token", "unsupported-origin", "wrong-origin", "index", "omitted-index", "complete", "missing-handle", "not-started", "missing-checkpoint", "submitting", "active", "candidate-hint"} {
		t.Run(kind, func(t *testing.T) {
			f, owner, r := cancelFixture(t)
			switch kind {
			case "token":
				r.ExpectedInspectionToken = contracts.Hash([]byte("stale"))
			case "unsupported-origin":
				r.ExpectedOrigin = "https://synthetic.invalid"
			case "wrong-origin":
				r.ExpectedOrigin = "https://storage.googleapis.com"
			case "index":
				n := 100
				r.UploadIndex = &n
			case "omitted-index":
				r.UploadIndex = nil
			case "submitting":
				cancelAlterOwner(t, f.c, owner.ID, func(o *ManagedSession) { o.Phase = ManagedSubmitting })
			case "active":
				cancelAlterOwner(t, f.c, owner.ID, func(o *ManagedSession) { o.ActiveInstance = "held-original-operation" })
			case "candidate-hint":
				cancelAlterOwner(t, f.c, owner.ID, func(o *ManagedSession) {
					o.CandidateExecution = &kaggle.Ref{Owner: "synthetic", Slug: "hint", Version: 1, Private: true}
				})
			case "missing-checkpoint":
				if _, err := f.c.db.Exec("UPDATE managed_sessions SET input_stage=NULL WHERE id=?", owner.ID); err != nil {
					t.Fatal(err)
				}
			default:
				tx, err := f.c.db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				state, _, err := managedCPUInputRead(tx, owner.ID)
				tx.Rollback()
				if err != nil {
					t.Fatal(err)
				}
				switch kind {
				case "complete":
					state.Uploads[0].Complete = true
				case "missing-handle":
					state.Uploads[0].Token = ""
					state.Uploads[0].CreateURL = ""
				case "not-started":
					state.Uploads[0] = kaggle.CPUInputUploadState{}
				}
				if _, err = f.c.db.Exec("UPDATE managed_sessions SET input_stage=? WHERE id=?", encoded(state), owner.ID); err != nil {
					t.Fatal(err)
				}
			}
			// Use fresh tokens for changed snapshots: these cases must reject the
			// underlying unsafe state, not merely an incidental stale token.
			if kind != "token" {
				tx, err := f.c.db.Begin()
				if err != nil {
					t.Fatal(err)
				}
				snapshot, err := readPreparationSnapshot(tx, owner.ID)
				tx.Rollback()
				if err != nil {
					t.Fatal(err)
				}
				r.ExpectedInspectionToken = snapshot.view.InspectionToken
			}
			before := ingressCount(t, f.c, "requests")
			calls := 0
			if rejected, err := f.c.cancelPreparationUpload(context.Background(), r, cancelClient(499, &calls)); err == nil || rejected != (contracts.PreparationCancelResult{}) {
				t.Fatal("unsafe cancellation accepted or emitted receipt", kind, rejected, err)
			}
			if calls != 0 || ingressCount(t, f.c, "requests") != before {
				t.Fatal("refusal consumed intent or contacted transport")
			}
		})
	}
}

func TestPreparationCancelOfflineAuthorityAndCallerCancellation(t *testing.T) {
	f, _, r := cancelFixture(t)
	calls := 0
	client := cancelClient(499, &calls)
	if _, err := cancelPreparationUpload(context.Background(), f.cfg.Root, r, client); err == nil || calls != 0 {
		t.Fatal("live root admitted cancellation")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := cancelPreparationUpload(ctx, f.cfg.Root, r, client); !errors.Is(err, context.Canceled) || calls != 0 {
		t.Fatal("canceled caller reached authority/effect", err)
	}
	if err := f.c.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := cancelPreparationUpload(context.Background(), f.cfg.Root, r, client)
	if err != nil || !got.CancellationAcknowledged || calls != 1 {
		t.Fatal(got, err, calls)
	}
}

func TestPreparationCancelNoCookiesOrRedirectOnLoopbackTLS(t *testing.T) {
	calls := 0
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodDelete || r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.URL.RawQuery != "upload_id=PRIVATE-CAPABILITY&x=%2F" {
			t.Error("transport changed original method/capability or attached credentials")
		}
		w.Header().Set("Location", "https://storage.googleapis.com/forbidden-second-request")
		w.WriteHeader(307)
	}))
	defer server.Close()
	loopback := server.Client().Transport
	u, _ := url.Parse(server.URL)
	client := &http.Client{Transport: cancelRoundTrip(func(r *http.Request) (*http.Response, error) {
		copy := r.Clone(r.Context())
		copy.URL = new(url.URL)
		*copy.URL = *r.URL
		copy.URL.Host = u.Host
		return loopback.RoundTrip(copy)
	})}
	jar, _ := cookiejar.New(nil)
	origin, _ := url.Parse("https://www.googleapis.com")
	jar.SetCookies(origin, []*http.Cookie{{Name: "credential", Value: "PRIVATE"}})
	client.Jar = jar
	status, ack, _, err := preparationCancelOnce(context.Background(), client, cancelSyntheticURL)
	if err == nil || status != 307 || ack || calls != 1 {
		t.Fatal("redirect followed or result misclassified", status, ack, err, calls)
	}
}
