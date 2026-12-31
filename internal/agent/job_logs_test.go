package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/artifacts"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
)

func jobLogIdentity() contracts.JobLogBatch {
	return contracts.JobLogBatch{SchemaVersion: 1, AssignmentID: "assignment", WorkerID: "worker", SessionID: "session"}
}

func TestJobLogsNormalizeBoundedChunksAndFlushPartialText(t *testing.T) {
	var batches []contracts.JobLogBatch
	logs := startJobLogs(context.Background(), jobLogIdentity(), func(_ context.Context, batch contracts.JobLogBatch) error {
		batches = append(batches, batch)
		return nil
	})
	parts := [][]byte{[]byte("partial "), {0xf0, 0x9f}, {0x98, 0x80}, {'\n', 0xff, 'x', '\n'}, []byte(strings.Repeat("é", 5000)), []byte("no trailing newline")}
	var original []byte
	for _, p := range parts {
		original = append(original, p...)
		if n, err := logs.Write(p); n != len(p) || err != nil {
			t.Fatal("observational Write refused bytes", n, err)
		}
	}
	logs.Close()
	var text strings.Builder
	for _, batch := range batches {
		if err := batch.Validate(); err != nil || batch.Dropped != 0 {
			t.Fatal("invalid/unnecessarily dropped batch", batch, err)
		}
		for _, entry := range batch.Entries {
			if !utf8.ValidString(entry.Data) || len(entry.Data) > contracts.MaxJobLogTextBytes {
				t.Fatal("unbounded or malformed text")
			}
			text.WriteString(entry.Data)
		}
	}
	if text.String() != strings.ToValidUTF8(string(original), "\ufffd") {
		t.Fatal("partial/oversized/split-rune stderr changed order or lost text")
	}
}

func TestJobLogsFloodDoesNotWaitForSinkAndReportsBoundedLoss(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var dropped int64
	logs := startJobLogs(context.Background(), jobLogIdentity(), func(_ context.Context, batch contracts.JobLogBatch) error {
		once.Do(func() { close(entered); <-release })
		dropped += batch.Dropped
		return nil
	})
	logs.Write([]byte("hold sink\n"))
	waitBarrier(t, entered)
	finished := make(chan struct{})
	go func() {
		for i := 0; i < 1024; i++ {
			logs.Write(bytes.Repeat([]byte("x"), 8192))
		}
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(time.Second):
		close(release)
		logs.Close()
		t.Fatal("application stderr waited for a blocked sink")
	}
	logs.mu.Lock()
	bounded := len(logs.queue) <= jobLogQueueEntries && len(logs.pending) <= contracts.MaxJobLogTextBytes && logs.dropped > 0
	logs.mu.Unlock()
	if !bounded {
		t.Fatal("flood escaped fixed memory bounds or hid loss")
	}
	close(release)
	logs.Close()
	if dropped == 0 {
		t.Fatal("usable finite/connected sink did not receive loss marker")
	}
}

func TestJobLogsNativeExplicitAckNoReplayAndUnavailableMarker(t *testing.T) {
	for _, failure := range []string{"offline", "missing-ack"} {
		t.Run(failure, func(t *testing.T) {
			first := make(chan struct{})
			var calls atomic.Int64
			var batches []contracts.JobLogBatch
			client := &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path != "/v1/job-logs" || req.Method != "POST" {
					return nil, errors.New("unexpected log operation")
				}
				var batch contracts.JobLogBatch
				if err := contracts.Decode(req.Body, &batch); err != nil || batch.Validate() != nil {
					return nil, errors.New("invalid native log batch")
				}
				batches = append(batches, batch)
				if calls.Add(1) == 1 {
					close(first)
					if failure == "offline" {
						return nil, errors.New("synthetic unavailable")
					}
					return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1})
				}
				return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Received: true})
			})}}
			logs := newJobLogs(context.Background(), &contracts.Assignment{AssignmentID: "assignment", WorkerID: "worker", SessionID: "session"}, client)
			logs.Write([]byte("not replayed\n"))
			waitBarrier(t, first)
			// Failure state alone must not create idle retry requests.
			time.Sleep(2 * jobLogFlushInterval)
			if calls.Load() != 1 {
				t.Fatal("best-effort logs retried an unavailable batch")
			}
			logs.Write([]byte("fresh text\n"))
			logs.Close()
			if len(batches) != 2 || batches[1].Dropped == 0 || !strings.Contains(batches[1].Entries[0].Data, "unavailable") {
				t.Fatal("explicit ACK failure/loss was hidden", batches)
			}
			for _, entry := range batches[1].Entries {
				if entry.Data == "not replayed\n" {
					t.Fatal("failed text was replayed")
				}
			}
		})
	}
}

func TestJobLogsNetworkCancellationJoinsRequestAndSender(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	entered := make(chan struct{})
	var active atomic.Int64
	client := &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
		active.Add(1)
		defer active.Add(-1)
		close(entered)
		<-req.Context().Done()
		return nil, req.Context().Err()
	})}}
	logs := newJobLogs(ctx, &contracts.Assignment{AssignmentID: "assignment", WorkerID: "worker", SessionID: "session"}, client)
	logs.Write([]byte("working")) // No newline must still be forwarded promptly.
	waitBarrier(t, entered)
	cancel()
	done := make(chan struct{})
	go func() { logs.Close(); close(done) }()
	waitBarrier(t, done)
	if active.Load() != 0 {
		t.Fatal("canceled request outlived joined sender")
	}
}

func TestJobLogsExitFlushIsBoundedByRequestDeadline(t *testing.T) {
	var requests atomic.Int64
	logs := startJobLogs(context.Background(), jobLogIdentity(), func(ctx context.Context, _ contracts.JobLogBatch) error {
		requests.Add(1)
		<-ctx.Done()
		return ctx.Err()
	})
	logs.Write([]byte("last partial text"))
	start := time.Now()
	logs.Close()
	if elapsed := time.Since(start); elapsed > jobLogIOTimeout+time.Second || requests.Load() == 0 {
		t.Fatal("shutdown failed to attempt bounded final flush", elapsed, requests.Load())
	}
}

func TestFiniteJobLogsRegularFileAndSafeJSONFraming(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "stderr-")
	if err != nil {
		t.Fatal(err)
	}
	previous := os.Stderr
	os.Stderr = file
	defer func() { os.Stderr = previous; file.Close() }()
	batch := jobLogIdentity()
	batch.Entries = []contracts.JobLogEntry{{Time: time.Now().UTC(), Data: "customer text\n{\"event\":\"not a separate event\"}\n\x00"}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err = finiteJobLogBatch(ctx, batch); err != nil {
		t.Fatal("unsupported regular-file deadline disabled finite logs", err)
	}
	if _, err = file.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(file)
	var observed contracts.JobLogBatch
	if err = decoder.Decode(&observed); err != nil || observed.Entries[0].Data != batch.Entries[0].Data {
		t.Fatal("unsafe finite text framing", observed, err)
	}
	if err = decoder.Decode(&observed); err != io.EOF {
		t.Fatal("customer newline injected another log record", err)
	}
}

func TestFiniteJobLogMaxBatchSplitsIntoBoundedProviderFrames(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "stderr-")
	if err != nil {
		t.Fatal(err)
	}
	previous := os.Stderr
	os.Stderr = file
	defer func() { os.Stderr = previous; file.Close() }()
	batch := jobLogIdentity()
	batch.Dropped = 123
	for i := 0; i < contracts.MaxJobLogEntries; i++ {
		// Control characters maximize inner JSON expansion; the provider then
		// escapes that JSON again when wrapping the stderr source record.
		character := "\x00"
		if i%2 == 1 {
			character = "x"
		}
		batch.Entries = append(batch.Entries, contracts.JobLogEntry{Time: time.Now().UTC(), Data: strings.Repeat(character, contracts.MaxJobLogTextBytes-1) + string(rune('A'+i))})
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err = finiteJobLogBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	lossOnly := jobLogIdentity()
	lossOnly.Dropped = 7
	if err = finiteJobLogBatch(ctx, lossOnly); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSuffix(data, []byte("\n")), []byte("\n"))
	if len(lines) != contracts.MaxJobLogEntries+1 {
		t.Fatal("finite entries were lost/combined", len(lines))
	}
	for i, line := range lines {
		providerFrame, err := json.Marshal(struct {
			Data string `json:"data"`
		}{string(line)})
		if err != nil || len(line) >= 64<<10 || len(providerFrame) >= 64<<10 {
			t.Fatal("finite line exceeded provider framing bound", len(line), len(providerFrame), err)
		}
		var record contracts.JobLogBatch
		if err = json.Unmarshal(line, &record); err != nil || record.Validate() != nil || record.AssignmentID != batch.AssignmentID || record.WorkerID != batch.WorkerID || record.SessionID != batch.SessionID {
			t.Fatal("invalid finite attribution/frame", record, err)
		}
		if i == contracts.MaxJobLogEntries {
			if len(record.Entries) != 0 || record.Dropped != lossOnly.Dropped {
				t.Fatal("loss-only batch was lost", record)
			}
			continue
		}
		if len(record.Entries) != 1 || record.Entries[0] != batch.Entries[i] {
			t.Fatal("finite entries changed order/text/time", i, record)
		}
		wantDropped := int64(0)
		if i == 0 {
			wantDropped = batch.Dropped
		}
		if record.Dropped != wantDropped {
			t.Fatal("loss marker repeated or disappeared", i, record.Dropped)
		}
	}
}

func TestConcurrentFiniteJobLogSendersJoinWithFilledPollablePipe(t *testing.T) {
	for _, mode := range []string{"deadline", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			read, write, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			previous := os.Stderr
			os.Stderr = write
			defer func() { os.Stderr = previous; write.Close(); read.Close() }()
			// Fill this actual deadline-capable pipe with no reader draining it.
			if err = write.SetWriteDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
				t.Fatal("fixture pipe lacks supported deadlines", err)
			}
			_, err = write.Write(bytes.Repeat([]byte("x"), 1<<20))
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatal("fixture did not fill a bounded pollable pipe", err)
			}
			if err = write.SetWriteDeadline(time.Time{}); err != nil {
				t.Fatal(err)
			}
			firstCtx, firstCancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			defer firstCancel()
			secondCtx, secondCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer secondCancel()
			entered := make(chan struct{}, 2)
			send := func(ctx context.Context, batch contracts.JobLogBatch) error {
				entered <- struct{}{}
				return finiteJobLogBatch(ctx, batch)
			}
			first := startJobLogs(firstCtx, jobLogIdentity(), send)
			second := startJobLogs(secondCtx, jobLogIdentity(), send)
			first.Write([]byte("first blocked finite sink\n"))
			second.Write([]byte("second blocked finite sink\n"))
			waitBarrier(t, entered)
			waitBarrier(t, entered)
			done := make(chan struct{})
			go func() {
				var group sync.WaitGroup
				for _, logs := range []*jobLogs{first, second} {
					group.Add(1)
					go func(logs *jobLogs) { defer group.Done(); logs.Close() }(logs)
				}
				group.Wait()
				close(done)
			}()
			if mode == "cancel" {
				firstCancel()
				secondCancel()
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				// Unblock the fixture before failing, never leak a sender into
				// another test or restore the shared stderr while it is active.
				write.Close()
				<-done
				t.Fatal("shared deadline reset stranded an active finite sender")
			}
			if len(finiteJobLogSink) != 0 {
				t.Fatal("finite sink token outlived joined senders")
			}
		})
	}
}

func TestJobLogRealChildProgressBeforeExitProtocolAndFiniteExposure(t *testing.T) {
	for _, backend := range []string{"native", "finite"} {
		t.Run(backend, func(t *testing.T) {
			binary, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			root := t.TempDir()
			store, err := artifacts.New(filepath.Join(root, "blobs"), 1<<20)
			if err != nil {
				t.Fatal(err)
			}
			gate := filepath.Join(root, "observed-progress")
			work := testWork()
			now := time.Now()
			work.Assignment.StopNewUnitsAt, work.Assignment.TerminateAt, work.Assignment.HandoffDeadline = now.Add(4*time.Second), now.Add(5*time.Second), now.Add(6*time.Second)
			r := runner{cfg: Config{Root: root, RuntimeArgv: []string{binary, "-test.run=^TestBoundedLogApplicationHelper$", "--"}}, testEnvironment: []string{"HERMES_TEST_LOG_LEAF=1", "HERMES_TEST_LOG_PROGRESS_GATE=" + gate}, j: journal{Work: work, ReceiptWall: now.UTC()}, store: store, received: now}
			var seen atomic.Bool
			observe := func(batch contracts.JobLogBatch) error {
				if err := batch.Validate(); err != nil || batch.AssignmentID != work.Assignment.AssignmentID || batch.WorkerID != work.Assignment.WorkerID || batch.SessionID != work.Assignment.SessionID {
					return errors.New("lost original assignment log attribution")
				}
				for _, entry := range batch.Entries {
					if strings.Contains(entry.Data, "application preparing") {
						seen.Store(true)
						return os.WriteFile(gate, []byte("release real leaf"), 0600)
					}
				}
				return nil
			}
			var readDone chan error
			var write *os.File
			if backend == "native" {
				r.cfg.Client = &controllerclient.Client{URL: "https://synthetic.invalid", HTTP: &http.Client{Transport: testTransport(func(req *http.Request) (*http.Response, error) {
					var batch contracts.JobLogBatch
					if err := contracts.Decode(req.Body, &batch); err != nil {
						return nil, err
					}
					if err := observe(batch); err != nil {
						return nil, err
					}
					return shutdownResponse(contracts.Acknowledgment{SchemaVersion: 1, Received: true})
				})}}
			} else {
				read, pipe, err := os.Pipe()
				if err != nil {
					t.Fatal(err)
				}
				write = pipe
				previous := os.Stderr
				os.Stderr = write
				t.Cleanup(func() { os.Stderr = previous; write.Close(); read.Close() })
				readDone = make(chan error, 1)
				go func() {
					decoder := json.NewDecoder(read)
					for {
						var batch contracts.JobLogBatch
						if err := decoder.Decode(&batch); err != nil {
							if err == io.EOF {
								err = nil
							}
							readDone <- err
							return
						}
						if err := observe(batch); err != nil {
							readDone <- err
							return
						}
					}
				}()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			if err = r.execute(ctx); err != nil || !seen.Load() || !r.j.Quiescent || r.j.Uncertain || !r.terminalPersisted || len(r.j.Candidates) != 1 {
				t.Fatal("stderr flood/progress changed protocol, positive exit or result", err, r.j)
			}
			if readDone != nil {
				write.Close()
				if err := <-readDone; err != nil {
					t.Fatal("finite stderr was not safely framed attributed JSON", err)
				}
			}
		})
	}
}
