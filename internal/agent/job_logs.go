package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"hermes/internal/contracts"
	"hermes/internal/controllerclient"
	"os"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const jobLogQueueEntries = 64
const jobLogFlushInterval = 250 * time.Millisecond
const jobLogIOTimeout = 2 * time.Second

// jobLogs is observational only. Neither a slow consumer nor log loss can fail
// the application, its protocol, result publication or lifecycle journal.
// The retained queue is bounded by64 *4096 bytes plus one partial raw chunk.
// Dropped counts discarded text bytes, not application units or result bytes.
type jobLogs struct {
	mu          sync.Mutex
	pending     []byte
	queue       chan contracts.JobLogEntry
	dropped     int64
	unavailable bool
	closed      bool
	stopAt      time.Time
	wake        chan struct{}
	stop        chan struct{}
	done        chan struct{}
	ctx         context.Context
	identity    contracts.JobLogBatch
	send        func(context.Context, contracts.JobLogBatch) error
	once        sync.Once
}

func newJobLogs(ctx context.Context, a *contracts.Assignment, client *controllerclient.Client) *jobLogs {
	send := finiteJobLogBatch
	if client != nil {
		send = func(ctx context.Context, batch contracts.JobLogBatch) error {
			var ack contracts.Acknowledgment
			if err := client.Do(ctx, "POST", "/v1/job-logs", batch, &ack); err != nil {
				return err
			}
			if ack.SchemaVersion != contracts.Version || !ack.Received {
				return errors.New("job log acknowledgment unavailable")
			}
			return nil
		}
	}
	return startJobLogs(ctx, contracts.JobLogBatch{SchemaVersion: contracts.Version, AssignmentID: a.AssignmentID, WorkerID: a.WorkerID, SessionID: a.SessionID}, send)
}

func startJobLogs(ctx context.Context, identity contracts.JobLogBatch, send func(context.Context, contracts.JobLogBatch) error) *jobLogs {
	l := &jobLogs{ctx: ctx, identity: identity, send: send, queue: make(chan contracts.JobLogEntry, jobLogQueueEntries), pending: make([]byte, 0, contracts.MaxJobLogTextBytes), wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
	go l.run()
	return l
}

func (l *jobLogs) Write(p []byte) (int, error) {
	n := len(p)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		l.dropped += int64(n)
		return n, nil
	}
	for len(p) > 0 {
		if len(l.queue) == cap(l.queue) {
			l.dropped += int64(len(p) + len(l.pending))
			l.pending = l.pending[:0]
			break
		}
		count := min(len(p), contracts.MaxJobLogTextBytes-len(l.pending))
		if newline := bytes.IndexByte(p[:count], '\n'); newline >= 0 {
			count = newline + 1
		}
		l.pending = append(l.pending, p[:count]...)
		p = p[count:]
		if l.pending[len(l.pending)-1] == '\n' || len(l.pending) == contracts.MaxJobLogTextBytes {
			l.flushLocked(false)
		}
	}
	select {
	case l.wake <- struct{}{}:
	default:
	}
	return n, nil
}

// Preserve a UTF8 rune divided between Write calls or bounded raw chunks.
// Invalid complete bytes are replaced; normalized text is split again because
// replacement characters can be larger than their original invalid byte.
func (l *jobLogs) flushLocked(final bool) {
	end := len(l.pending)
	if !final && end > 0 {
		start := end - 1
		for start > 0 && !utf8.RuneStart(l.pending[start]) && end-start < utf8.UTFMax {
			start--
		}
		if !utf8.FullRune(l.pending[start:]) {
			end = start
		}
	}
	text := strings.ToValidUTF8(string(l.pending[:end]), "\ufffd")
	for len(text) > 0 {
		n := min(len(text), contracts.MaxJobLogTextBytes)
		for n < len(text) && !utf8.RuneStart(text[n]) {
			n--
		}
		entry := contracts.JobLogEntry{Time: time.Now().UTC(), Data: strings.Clone(text[:n])}
		select {
		case l.queue <- entry:
		default:
			l.dropped += int64(len(text))
			text = ""
			continue
		}
		text = text[n:]
	}
	copy(l.pending, l.pending[end:])
	l.pending = l.pending[:len(l.pending)-end]
}

func (l *jobLogs) take(final bool) contracts.JobLogBatch {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.flushLocked(final)
	batch := l.identity
	// A failed batch is never retried. Its loss marker accompanies fresh text
	// or a final flush, rather than causing idle network retries of its own.
	if len(l.queue) == 0 && (!final || l.dropped == 0) {
		return batch
	}
	batch.Dropped, l.dropped = l.dropped, 0
	if l.unavailable {
		batch.Entries = append(batch.Entries, contracts.JobLogEntry{Time: time.Now().UTC(), Data: "[hermes: previous stderr forwarding unavailable; text was dropped]"})
		l.unavailable = false
	}
	for len(batch.Entries) < contracts.MaxJobLogEntries {
		select {
		case entry := <-l.queue:
			batch.Entries = append(batch.Entries, entry)
		default:
			return batch
		}
	}
	return batch
}

func (l *jobLogs) forward(ctx context.Context, batch contracts.JobLogBatch) {
	request, cancel := context.WithTimeout(ctx, jobLogIOTimeout)
	err := l.send(request, batch)
	cancel()
	if err != nil {
		l.mu.Lock()
		l.dropped += batch.Dropped
		for _, entry := range batch.Entries {
			l.dropped += int64(len(entry.Data))
		}
		l.unavailable = true
		l.mu.Unlock()
	}
}

func (l *jobLogs) run() {
	defer close(l.done)
	tick := time.NewTicker(jobLogFlushInterval)
	defer tick.Stop()
	for {
		select {
		case <-l.ctx.Done():
			return
		case <-l.stop:
			l.mu.Lock()
			cutoff := l.stopAt
			l.mu.Unlock()
			ctx, cancel := context.WithDeadline(l.ctx, cutoff)
			defer cancel()
			for ctx.Err() == nil {
				batch := l.take(true)
				if len(batch.Entries) == 0 && batch.Dropped == 0 {
					return
				}
				l.forward(ctx, batch)
				// A final failed loss marker alone must not retry forever.
				if len(l.queue) == 0 {
					return
				}
			}
			return
		case <-l.wake:
		case <-tick.C:
		}
		batch := l.take(false)
		if len(batch.Entries) > 0 || batch.Dropped > 0 {
			l.forward(l.ctx, batch)
		}
	}
}

func (l *jobLogs) Close() {
	l.once.Do(func() {
		l.mu.Lock()
		l.closed, l.stopAt = true, time.Now().Add(jobLogIOTimeout)
		l.mu.Unlock()
		close(l.stop)
	})
	<-l.done
}

// Keep finite stderr distinct from stdout protocol and frame untrusted newlines
// as JSON data. Pollable inherited files get the same bounded write deadline.
// Regular files/terminals still log when deadlines are unsupported; like normal
// process logging, their filesystem/device write latency has no hard guarantee.
// Finite assignments share the inherited file, including its write deadline.
// Keep Set/Write/Reset indivisible without making a waiting sender outlive its
// original request cutoff. This token protects only that one process-local sink.
var finiteJobLogSink = make(chan struct{}, 1)

func finiteJobLogBatch(ctx context.Context, batch contracts.JobLogBatch) error {
	select {
	case finiteJobLogSink <- struct{}{}:
		defer func() { <-finiteJobLogSink }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	if err := os.Stderr.SetWriteDeadline(deadline); err == nil {
		defer os.Stderr.SetWriteDeadline(time.Time{})
	}
	write := func(record contracts.JobLogBatch) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		body, err := json.Marshal(record)
		if err != nil {
			return err
		}
		_, err = os.Stderr.Write(append(body, '\n'))
		return err
	}
	if len(batch.Entries) == 0 {
		return write(batch) // Preserve a loss-only observation.
	}
	// Provider log records have a64KiB frame limit. One bounded entry per
	// finite line fits even after JSON escaping and the provider's own framing.
	// Native HTTP batches keep their ordinary16-entry bound.
	record := batch
	for _, entry := range batch.Entries {
		record.Entries = []contracts.JobLogEntry{entry}
		if err := write(record); err != nil {
			return err
		}
		record.Dropped = 0
	}
	return nil
}
