package metricqueue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/Boym323/HomeMonitor/internal/series"
)

type recordingWriter struct {
	mu       sync.Mutex
	batches  [][]series.Sample
	failures atomic.Int32
}

type contextBlockingWriter struct{ started chan struct{} }

type ambiguousAckWriter struct {
	mu      sync.Mutex
	calls   int
	batches [][]series.Sample
}

func (w *ambiguousAckWriter) Write(_ context.Context, samples []series.Sample) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.calls++
	w.batches = append(w.batches, append([]series.Sample(nil), samples...))
	if w.calls == 1 {
		return errors.New("synthetic response lost after downstream acceptance")
	}
	return nil
}

func (w contextBlockingWriter) Write(ctx context.Context, _ []series.Sample) error {
	close(w.started)
	<-ctx.Done()
	return ctx.Err()
}

func (w *recordingWriter) Write(_ context.Context, samples []series.Sample) error {
	if w.failures.Add(-1) >= 0 {
		return errors.New("synthetic delivery failure")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	copyBatch := append([]series.Sample(nil), samples...)
	w.batches = append(w.batches, copyBatch)
	return nil
}

func fixtureBatch() []series.Sample {
	return []series.Sample{{Metric: "synthetic_temperature", Unit: "C", Kind: series.Gauge, Labels: map[string]string{"device": "test-device"}, Time: time.Date(2026, 12, 11, 12, 0, 0, 123000000, time.UTC), Value: 21.5}}
}

func TestEncodeRecordStopsAtPersistentBatchLimit(t *testing.T) {
	value := strings.Repeat("x", 256)
	samples := make([]series.Sample, 10000)
	for i := range samples {
		samples[i] = series.Sample{Metric: "synthetic_value", Unit: "count", Kind: series.Gauge, Labels: map[string]string{"payload": value}, Time: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC), Value: 1}
	}
	_, err := encodeRecord(record{EnqueuedAt: time.Now().UTC(), Samples: samples})
	if !errors.Is(err, ErrBatchTooLarge) {
		t.Fatalf("oversized record error=%v want %v", err, ErrBatchTooLarge)
	}
}

func TestOpenQueueLockDoesNotFollowSymlinks(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, nil, 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, ".lock")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	file, err := openQueueLockFile(link)
	if err == nil {
		_ = file.Close()
		t.Fatal("queue lock open followed a symlink")
	}
}

func TestOpenRejectsSymlinkedDirectoryAncestor(t *testing.T) {
	root := t.TempDir()
	actual := filepath.Join(root, "actual")
	if err := os.Mkdir(actual, 0700); err != nil {
		t.Fatal(err)
	}
	private := filepath.Join(actual, "private")
	if err := os.Mkdir(private, 0700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "linked")
	if err := os.Symlink(actual, link); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(filepath.Join(link, "private", "queue"), 1<<20, &recordingWriter{}); err == nil {
		t.Fatal("accepted queue path beneath a symlinked ancestor")
	}
}

func TestReadQueueFileDoesNotFollowSymlinks(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, []byte("synthetic"), 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "record.batch")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if _, err := readQueueFile(link, 32); err == nil {
		t.Fatal("queue record open followed a symlink")
	}
}

func TestEncodeRecordPreservesJSONRecordFormat(t *testing.T) {
	batch := record{EnqueuedAt: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC), Samples: fixtureBatch()}
	want, err := json.Marshal(batch)
	if err != nil {
		t.Fatal(err)
	}
	got, err := encodeRecord(batch)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("encoded persistent record changed format:\n got %s\nwant %s", got, want)
	}
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for !condition() {
		select {
		case <-deadline:
			t.Fatal("condition not reached")
		case <-time.After(time.Millisecond):
		}
	}
}

func TestQueuePersistsTimestampedBatchAcrossRestartAndAcknowledgesSuccess(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	q, err := Open(dir, 1<<20, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	batch := fixtureBatch()
	if err := q.Write(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	if got := q.Status(); got.PendingBatches != 1 || got.PendingBytes == 0 {
		t.Fatalf("batch was not durably queued: %+v", got)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}

	writer := &recordingWriter{}
	q, err = Open(dir, 1<<20, writer)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()
	waitFor(t, func() bool {
		writer.mu.Lock()
		defer writer.mu.Unlock()
		return q.Status().PendingBatches == 0 && len(writer.batches) == 1
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if len(writer.batches) != 1 || len(writer.batches[0]) != 1 || !writer.batches[0][0].Time.Equal(batch[0].Time) || writer.batches[0][0].Labels["device"] != "test-device" {
		t.Fatalf("replayed batch lost its original identity or timestamp: %+v", writer.batches)
	}
}

func TestQueueCancellationLeavesUndeliveredBatchForRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	blocked := contextBlockingWriter{started: make(chan struct{})}
	q, err := Open(dir, 1<<20, blocked)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Write(context.Background(), fixtureBatch()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()
	select {
	case <-blocked.started:
	case <-time.After(time.Second):
		t.Fatal("queue worker did not begin delivery")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("queue cancellation returned an error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("context-aware delivery did not stop with the queue worker")
	}
	if got := q.Status(); got.PendingBatches != 1 || got.Uncertain {
		t.Fatalf("canceled delivery was not retained as certain pending data: %+v", got)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}

	replayWriter := &recordingWriter{}
	reopened, err := Open(dir, 1<<20, replayWriter)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.Status(); got.PendingBatches != 1 {
		t.Fatalf("pending batch did not survive process restart: %+v", got)
	}
	replayCtx, replayCancel := context.WithCancel(context.Background())
	defer replayCancel()
	replayDone := make(chan error, 1)
	go func() { replayDone <- reopened.Run(replayCtx) }()
	waitFor(t, func() bool { return reopened.Status().PendingBatches == 0 })
	replayCancel()
	if err := <-replayDone; err != nil {
		t.Fatal(err)
	}
	replayWriter.mu.Lock()
	defer replayWriter.mu.Unlock()
	if len(replayWriter.batches) != 1 || !replayWriter.batches[0][0].Time.Equal(fixtureBatch()[0].Time) {
		t.Fatalf("restarted queue did not replay the original batch: %+v", replayWriter.batches)
	}
}

func TestQueueRejectsBatchBeyondDiskLimitAndReportsDrop(t *testing.T) {
	q, err := Open(filepath.Join(t.TempDir(), "metrics"), 1, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Write(context.Background(), fixtureBatch()); !errors.Is(err, ErrFull) {
		t.Fatalf("expected bounded queue error, got %v", err)
	}
	status := q.Status()
	if status.DroppedBatches != 1 || status.PendingBatches != 0 {
		t.Fatalf("queue saturation was not visible: %+v", status)
	}
}

func TestQueueRejectsUncertaintyFIFOWithoutReadingIt(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(dir, ".uncertain")
	if err := syscall.Mkfifo(marker, 0600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		q, err := Open(dir, 1<<20, &recordingWriter{})
		if q != nil {
			_ = q.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("opened queue with a non-regular uncertainty marker")
		}
	case <-time.After(time.Second):
		t.Fatal("queue blocked while reading a non-regular uncertainty marker")
	}
}

func TestQueueRejectsInterruptedUncertaintyMarker(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	tempMarker := filepath.Join(dir, ".tmp-uncertain-incomplete")
	if err := os.WriteFile(tempMarker, []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	if q, err := Open(dir, 1<<20, &recordingWriter{}); err == nil {
		q.Close()
		t.Fatal("opened queue after an interrupted uncertainty marker")
	}
	if _, err := os.Stat(tempMarker); err != nil {
		t.Fatalf("interrupted uncertainty marker was removed: %v", err)
	}
}

func TestQueueUncertainDropCountPersistenceIsVisible(t *testing.T) {
	q, err := Open(filepath.Join(t.TempDir(), "metrics"), 1, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	q.syncDir = func(string) error { return errors.New("synthetic directory sync failure") }
	if err := q.Write(context.Background(), fixtureBatch()); !errors.Is(err, ErrUncertain) {
		t.Fatalf("drop count persistence failure returned %v, want ErrUncertain", err)
	}
	status := q.Status()
	if !status.Uncertain || !status.LastDeliveryError || status.DroppedBatches != 1 {
		t.Fatalf("uncertain drop was not visible in status: %+v", status)
	}
	if err := q.Run(context.Background()); !errors.Is(err, ErrUncertain) {
		t.Fatalf("queue permitted delivery after uncertain drop persistence: %v", err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(q.dir, 1, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if status := reopened.Status(); !status.Uncertain || status.DroppedBatches != 1 {
		t.Fatalf("restart forgot uncertain loss accounting: %+v", status)
	}
}

func TestQueuePersistsDroppedBatchCountAcrossRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	q, err := Open(dir, 1, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := q.Write(context.Background(), fixtureBatch()); !errors.Is(err, ErrFull) {
			t.Fatalf("expected bounded queue error on attempt %d, got %v", i+1, err)
		}
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, 1, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.Status().DroppedBatches; got != 2 {
		t.Fatalf("dropped batch count after restart=%d want 2", got)
	}
}

func TestQueueRetainsBatchUntilDownstreamSucceeds(t *testing.T) {
	writer := &recordingWriter{}
	writer.failures.Store(1)
	q, err := Open(filepath.Join(t.TempDir(), "metrics"), 1<<20, writer)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Write(context.Background(), fixtureBatch()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()
	waitFor(t, func() bool { return q.Status().LastDeliveryError && q.Status().PendingBatches == 1 })
	waitFor(t, func() bool { return q.Status().PendingBatches == 0 })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestQueueAmbiguousAcknowledgementReplaysIdenticalOriginalBatch(t *testing.T) {
	writer := &ambiguousAckWriter{}
	q, err := Open(filepath.Join(t.TempDir(), "metrics"), 1<<20, writer)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	want := fixtureBatch()
	if err := q.Write(context.Background(), want); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()
	waitFor(t, func() bool { return q.Status().PendingBatches == 0 })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if writer.calls != 2 || len(writer.batches) != 2 {
		t.Fatalf("ambiguous acknowledgement did not retry exactly once: calls=%d batches=%d", writer.calls, len(writer.batches))
	}
	for i, batch := range writer.batches {
		if len(batch) != len(want) || batch[0].Metric != want[0].Metric || batch[0].Value != want[0].Value || !batch[0].Time.Equal(want[0].Time) || batch[0].Labels["device"] != want[0].Labels["device"] {
			t.Fatalf("delivery %d changed the original batch identity or timestamp: %+v", i, batch)
		}
	}
	if got := q.Status(); got.Retries != 1 || got.PendingBatches != 0 {
		t.Fatalf("ambiguous retry state is incorrect: %+v", got)
	}
}

func TestQueueUncertainAcknowledgementIsVisibleAndStopsDelivery(t *testing.T) {
	writer := &recordingWriter{}
	q, err := Open(filepath.Join(t.TempDir(), "metrics"), 1<<20, writer)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Write(context.Background(), fixtureBatch()); err != nil {
		t.Fatal(err)
	}
	q.syncDir = func(string) error { return errors.New("synthetic directory sync failure") }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("uncertain acknowledgement did not stop the queue worker")
		}
	case <-time.After(time.Second):
		t.Fatal("queue worker did not report the uncertain acknowledgement")
	}
	status := q.Status()
	if !status.Uncertain || !status.LastDeliveryError || status.PendingBatches != 1 {
		t.Fatalf("uncertain acknowledgement was not visible: %+v", status)
	}
	if _, _, _, err := q.peek(); !errors.Is(err, ErrUncertain) {
		t.Fatalf("queue permitted delivery after uncertain acknowledgement: %v", err)
	}
}

func TestQueueAcknowledgementUncertaintySurvivesRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	writer := &recordingWriter{}
	q, err := Open(dir, 1<<20, writer)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Write(context.Background(), fixtureBatch()); err != nil {
		t.Fatal(err)
	}
	var syncCalls atomic.Int32
	q.syncDir = func(path string) error {
		if syncCalls.Add(1) == 1 {
			return errors.New("synthetic acknowledgement directory sync failure")
		}
		return syncDirectory(path)
	}
	done := make(chan error, 1)
	go func() { done <- q.Run(context.Background()) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("uncertain acknowledgement did not stop the queue worker")
		}
	case <-time.After(time.Second):
		t.Fatal("queue worker did not report the uncertain acknowledgement")
	}
	if _, err := os.Stat(filepath.Join(dir, ".uncertain")); err != nil {
		t.Fatalf("acknowledgement uncertainty marker was not persisted: %v", err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}

	reopenedWriter := &recordingWriter{}
	reopened, err := Open(dir, 1<<20, reopenedWriter)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.Status(); !got.Uncertain || !got.LastDeliveryError {
		t.Fatalf("restart forgot acknowledgement uncertainty: %+v", got)
	}
	if err := reopened.Run(context.Background()); !errors.Is(err, ErrUncertain) {
		t.Fatalf("reopened uncertain queue run error=%v want %v", err, ErrUncertain)
	}
	reopenedWriter.mu.Lock()
	defer reopenedWriter.mu.Unlock()
	if len(reopenedWriter.batches) != 0 {
		t.Fatalf("uncertain queue delivered data after restart: %+v", reopenedWriter.batches)
	}
}

func TestQueueUncertainEnqueueRemainsVisibleAndBlocksAfterRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	q, err := Open(dir, 1<<20, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	q.syncDir = func(string) error { return errors.New("synthetic directory sync failure") }
	if err := q.Write(context.Background(), fixtureBatch()); !errors.Is(err, ErrUncertain) {
		t.Fatalf("uncertain enqueue returned %v, want ErrUncertain", err)
	}
	if got := q.Status(); !got.Uncertain || got.PendingBatches != 1 {
		t.Fatalf("uncertain enqueue was not visible: %+v", got)
	}
	if err := q.Run(context.Background()); !errors.Is(err, ErrUncertain) {
		t.Fatalf("uncertain queue continued delivery: %v", err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}

	writer := &recordingWriter{}
	reopened, err := Open(dir, 1<<20, writer)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.Status(); !got.Uncertain || !got.LastDeliveryError || got.PendingBatches != 1 {
		t.Fatalf("restart did not preserve the queued batch and its uncertainty: %+v", got)
	}
	if err := reopened.Run(context.Background()); !errors.Is(err, ErrUncertain) {
		t.Fatalf("restart permitted delivery with uncertain enqueue durability: %v", err)
	}
}

func TestQueueUncertainEnqueueDirectorySyncFailureSurvivesLostBatch(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	q, err := Open(dir, 1<<20, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	q.syncDir = func(string) error { return errors.New("synthetic directory sync failure") }
	if err := q.Write(context.Background(), fixtureBatch()); !errors.Is(err, ErrUncertain) {
		t.Fatalf("uncertain enqueue returned %v, want ErrUncertain", err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	batches, err := filepath.Glob(filepath.Join(dir, "*.batch"))
	if err != nil || len(batches) != 1 {
		t.Fatalf("queued batch files=%v err=%v, want one", batches, err)
	}
	if err := os.Remove(batches[0]); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, 1<<20, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if status := reopened.Status(); !status.Uncertain {
		t.Fatalf("restart forgot enqueue durability uncertainty after the batch disappeared: %+v", status)
	}
}

func TestQueueDoesNotSilentlyDiscardCorruptBatch(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "00000000000000000001.batch"), []byte("not-json"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, 1<<20, &recordingWriter{}); err == nil {
		t.Fatal("accepted corrupt persistent data")
	}
}

func TestQueueBoundsDirectoryEntriesBeforeLoading(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= maxBatches+4; i++ {
		name := filepath.Join(dir, ".tmp-overflow-"+strconv.Itoa(i))
		if err := os.WriteFile(name, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := Open(dir, 1<<20, &recordingWriter{}); err == nil {
		t.Fatal("accepted a queue directory exceeding the bounded entry count")
	}
}

func TestQueueRejectsUnknownPersistedRecordFields(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{
			name: "record",
			mutate: func(value map[string]any) {
				value["unexpected"] = true
			},
		},
		{
			name: "sample",
			mutate: func(value map[string]any) {
				samples := value["samples"].([]any)
				samples[0].(map[string]any)["unexpected"] = true
			},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "metrics")
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			data, err := json.Marshal(record{EnqueuedAt: time.Now().UTC(), Samples: fixtureBatch()})
			if err != nil {
				t.Fatal(err)
			}
			var value map[string]any
			if err := json.Unmarshal(data, &value); err != nil {
				t.Fatal(err)
			}
			test.mutate(value)
			data, err = json.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "00000000000000000001.batch"), data, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := Open(dir, 1<<20, &recordingWriter{}); err == nil {
				t.Fatal("accepted a persisted metric record with unknown fields")
			}
		})
	}
}

func TestQueueDoesNotAcknowledgeARecordThatBecomesEmpty(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	q, err := Open(dir, 1<<20, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err := q.Write(context.Background(), fixtureBatch()); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(record{EnqueuedAt: time.Now().UTC(), Samples: []series.Sample{}})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, q.entries[0].name)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if batch, _, ok, err := q.peek(); err == nil || ok || len(batch) != 0 {
		t.Fatalf("accepted empty replacement batch: batch=%v ok=%t err=%v", batch, ok, err)
	}
}

func TestQueueRejectsSequenceThatWouldOverflowAfterRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	q, err := Open(dir, 1<<20, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	q.nextSequence = ^uint64(0)
	if err := q.Write(context.Background(), fixtureBatch()); err == nil || !strings.Contains(err.Error(), "sequence exhausted") {
		t.Fatalf("write at exhausted sequence returned %v", err)
	}
	if status := q.Status(); status.PendingBatches != 0 || status.PendingBytes != 0 {
		t.Fatalf("sequence exhaustion partially enqueued a batch: %+v", status)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir, 1<<20, &recordingWriter{})
	if err != nil {
		t.Fatalf("queue could not reopen after sequence exhaustion: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestQueueSequenceExhaustionRemainsStickyDuringRecovery(t *testing.T) {
	maximum := ^uint64(0)
	if got := sequenceAfter(1, maximum); got != 0 {
		t.Fatalf("maximum observed sequence produced next=%d, want exhausted sentinel", got)
	}
	if got := sequenceAfter(0, 7); got != 0 {
		t.Fatalf("lower sequence cleared exhausted sentinel: got %d", got)
	}
	if got := sequenceAfter(8, 7); got != 8 {
		t.Fatalf("out-of-order lower sequence changed next=%d, want 8", got)
	}
}

func TestQueueDrainsPersistedMaximumSequenceAndResumesFromOne(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	q, err := Open(dir, 1<<20, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := encodeRecord(record{EnqueuedAt: time.Now().UTC(), Samples: fixtureBatch()})
	if err != nil {
		t.Fatal(err)
	}
	maxSequencePath := filepath.Join(dir, "18446744073709551615.batch")
	if err := os.WriteFile(maxSequencePath, data, 0600); err != nil {
		t.Fatal(err)
	}
	writer := &recordingWriter{}
	q, err = Open(dir, 1<<20, writer)
	if err != nil {
		t.Fatalf("queue could not open persisted final sequence for delivery: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()
	waitFor(t, func() bool {
		writer.mu.Lock()
		defer writer.mu.Unlock()
		return q.Status().PendingBatches == 0 && len(writer.batches) == 1
	})
	if err := q.Write(context.Background(), fixtureBatch()); err != nil {
		cancel()
		<-done
		q.Close()
		t.Fatalf("queue did not resume after draining final sequence: %v", err)
	}
	waitFor(t, func() bool { return q.Status().PendingBatches == 0 })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	writer.mu.Lock()
	defer writer.mu.Unlock()
	if len(writer.batches) != 2 {
		t.Fatalf("delivered batches=%d want 2", len(writer.batches))
	}
}

func TestQueueHasSingleProcessOwnership(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "metrics")
	first, err := Open(dir, 1<<20, &recordingWriter{})
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if _, err := Open(dir, 1<<20, &recordingWriter{}); err == nil {
		t.Fatal("allowed a second process to own the queue")
	}
}

func TestQueueDirectoryCreationSyncsEveryNewDirectoryEntry(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "data", "metrics", "queue")
	var synced []string
	if err := ensureQueueDirectory(dir, func(path string) error {
		synced = append(synced, path)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var want []string
	for current := dir; ; current = filepath.Dir(current) {
		parent := filepath.Dir(current)
		want = append(want, parent)
		if parent == current {
			break
		}
	}
	if len(synced) != len(want) {
		t.Fatalf("synced parent directories %v, want %v", synced, want)
	}
	for i := range want {
		if synced[i] != want[i] {
			t.Fatalf("synced parent directories %v, want %v", synced, want)
		}
	}
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		t.Fatalf("queue directory was not created: info=%v err=%v", info, err)
	}
}
