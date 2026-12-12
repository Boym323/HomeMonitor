// Package metricqueue provides a bounded, durable, at-least-once metric spool.
package metricqueue

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Boym323/HomeMonitor/internal/series"
)

const (
	maxBatchBytes = 1 << 20
	maxBatches    = 4096
	maxDirEntries = maxBatches + 4
	dirReadBatch  = 128
	// QueueSchemaVersion identifies persisted metric-batch compatibility.
	QueueSchemaVersion = 1
)

// Keep this marker format stable so an automatic rollback to an older release
// can still recognize an uncertain queue instead of rejecting an unknown file.
const uncertaintyMarker = "drop counter durability is uncertain\n"

var (
	ErrFull          = errors.New("metric queue capacity reached")
	ErrBatchTooLarge = errors.New("metric batch exceeds queue record limit")
	ErrUncertain     = errors.New("metric queue state is uncertain")
)

type Writer interface {
	Write(context.Context, []series.Sample) error
}

type Status struct {
	PendingBatches    int       `json:"pending_batches"`
	PendingBytes      int64     `json:"pending_bytes"`
	CapacityBytes     int64     `json:"capacity_bytes"`
	DroppedBatches    uint64    `json:"dropped_batches"`
	Retries           uint64    `json:"retries"`
	OldestAgeMS       int64     `json:"oldest_age_ms"`
	LastDeliveryError bool      `json:"last_delivery_error"`
	LastSuccess       time.Time `json:"last_success,omitempty"`
	Uncertain         bool      `json:"uncertain"`
}

type record struct {
	EnqueuedAt time.Time       `json:"enqueued_at"`
	Samples    []series.Sample `json:"samples"`
}

type entry struct {
	name       string
	size       int64
	enqueuedAt time.Time
}

type Queue struct {
	mu           sync.Mutex
	dir          string
	capacity     int64
	downstream   Writer
	lockFile     *os.File
	entries      []entry
	pendingBytes int64
	nextSequence uint64
	dropped      uint64
	retries      uint64
	lastError    bool
	lastSuccess  time.Time
	uncertain    bool
	running      bool
	notify       chan struct{}
	syncDir      func(string) error
}

// Open creates or opens a private queue directory. maxBytes bounds queued data;
// each record is individually fsynced before Write reports success.
func Open(dir string, maxBytes int64, downstream Writer) (*Queue, error) {
	if dir == "" || !filepath.IsAbs(dir) || strings.ContainsRune(dir, '\x00') || maxBytes < 1 || maxBytes > 1<<30 || downstream == nil {
		return nil, errors.New("invalid metric queue settings")
	}
	if hasSymlinkComponent(dir) {
		return nil, errors.New("metric queue path contains a symlink")
	}
	if err := ensureQueueDirectory(dir, syncDirectory); err != nil {
		return nil, errors.New("metric queue directory unavailable")
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("metric queue directory must be a non-writable-by-others directory")
	}
	lockPath := filepath.Join(dir, ".lock")
	if info, err := os.Lstat(lockPath); err == nil && (!info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0) {
		return nil, errors.New("metric queue lock file is unsafe")
	} else if err != nil && !os.IsNotExist(err) {
		return nil, errors.New("metric queue lock unavailable")
	}
	lockFile, err := openQueueLockFile(lockPath)
	if err != nil {
		return nil, errors.New("metric queue lock unavailable")
	}
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lockFile.Close()
		return nil, errors.New("metric queue is already owned by another process")
	}
	q := &Queue{dir: dir, capacity: maxBytes, downstream: downstream, lockFile: lockFile, notify: make(chan struct{}, 1), nextSequence: 1, syncDir: syncDirectory}
	if err := q.load(); err != nil {
		_ = q.Close()
		return nil, err
	}
	return q, nil
}

func openQueueLockFile(path string) (*os.File, error) {
	fd, err := syscall.Open(path, syscall.O_CREAT|syscall.O_RDWR|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

func readQueueFile(path string, maxBytes int64) ([]byte, error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() < 0 || info.Size() > maxBytes {
		return nil, errors.New("metric queue file is not regular or exceeds its limit")
	}
	data, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil || int64(len(data)) > maxBytes {
		return nil, errors.New("metric queue file cannot be read within its limit")
	}
	return data, nil
}

func hasSymlinkComponent(path string) bool {
	for current := filepath.Clean(path); ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if err == nil && info.Mode()&os.ModeSymlink != 0 {
			return true
		}
		if err != nil && !os.IsNotExist(err) {
			return true
		}
		parent := filepath.Dir(current)
		if parent == current {
			return false
		}
	}
}

func ensureQueueDirectory(dir string, syncDir func(string) error) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	// Sync every directory entry along the path. MkdirAll may have created
	// several ancestors, and syncing only the leaf's parent would not make
	// those ancestor entries durable. Repeating this on Open also retries a
	// previously failed directory sync before the queue accepts new samples.
	for current := dir; ; current = filepath.Dir(current) {
		parent := filepath.Dir(current)
		if err := syncDir(parent); err != nil {
			return err
		}
		if parent == current {
			return nil
		}
	}
}

func (q *Queue) load() error {
	directory, err := os.Open(q.dir)
	if err != nil {
		return errors.New("metric queue directory cannot be read")
	}
	defer directory.Close()
	entryCount := 0
	for {
		items, readErr := directory.ReadDir(dirReadBatch)
		entryCount += len(items)
		if entryCount > maxDirEntries {
			return errors.New("metric queue directory entry count limit exceeded")
		}
		for _, item := range items {
			name := item.Name()
			path := filepath.Join(q.dir, name)
			info, err := item.Info()
			if err != nil {
				return errors.New("metric queue entry cannot be inspected")
			}
			if strings.HasPrefix(name, ".tmp-uncertain-") {
				return errors.New("metric queue uncertainty marker was not committed")
			}
			if strings.HasPrefix(name, ".tmp-") {
				if !info.Mode().IsRegular() {
					return errors.New("invalid temporary metric queue entry")
				}
				if err := os.Remove(path); err != nil {
					return errors.New("stale queue temporary could not be removed")
				}
				continue
			}
			if name == ".lock" {
				continue
			}
			if name == ".dropped" {
				if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 || info.Size() != 8 {
					return errors.New("metric queue drop count is invalid")
				}
				data, err := readQueueFile(path, 8)
				if err != nil || len(data) != 8 {
					return errors.New("metric queue drop count cannot be read")
				}
				q.dropped = binary.BigEndian.Uint64(data)
				continue
			}
			if name == ".uncertain" {
				if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 || info.Size() != int64(len(uncertaintyMarker)) {
					return errors.New("metric queue uncertainty marker is invalid")
				}
				data, err := readQueueFile(path, int64(len(uncertaintyMarker)))
				if err != nil || string(data) != uncertaintyMarker {
					return errors.New("metric queue uncertainty marker is invalid")
				}
				q.uncertain = true
				q.lastError = true
				continue
			}
			seq, parseErr := strconv.ParseUint(strings.TrimSuffix(name, ".batch"), 10, 64)
			if !strings.HasSuffix(name, ".batch") || parseErr != nil || fmt.Sprintf("%020d.batch", seq) != name || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
				return errors.New("unexpected metric queue entry")
			}
			if info.Size() < 1 || info.Size() > maxBatchBytes || q.pendingBytes+info.Size() > q.capacity {
				return errors.New("metric queue record or capacity is invalid")
			}
			data, err := readQueueFile(path, maxBatchBytes)
			if err != nil {
				return errors.New("metric queue record cannot be read")
			}
			batch, err := decodeRecord(data)
			if err != nil || validateRecord(batch) != nil {
				return errors.New("metric queue record is corrupt")
			}
			q.entries = append(q.entries, entry{name: name, size: info.Size(), enqueuedAt: batch.EnqueuedAt})
			if len(q.entries) > maxBatches {
				return errors.New("metric queue batch count limit exceeded")
			}
			q.pendingBytes += info.Size()
			q.nextSequence = sequenceAfter(q.nextSequence, seq)
		}
		if readErr != nil {
			if readErr == io.EOF {
				break
			}
			return errors.New("metric queue directory cannot be read")
		}
	}
	sort.Slice(q.entries, func(i, j int) bool { return q.entries[i].name < q.entries[j].name })
	return nil
}

func sequenceAfter(current, observed uint64) uint64 {
	if current == 0 {
		return 0
	}
	if observed == ^uint64(0) {
		return 0
	}
	if observed >= current {
		return observed + 1
	}
	return current
}

func decodeRecord(data []byte) (record, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var batch record
	if err := decoder.Decode(&batch); err != nil {
		return record{}, errors.New("invalid metric queue record")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return record{}, errors.New("metric queue record has trailing data")
	}
	return batch, nil
}

func encodeRecord(batch record) ([]byte, error) {
	var output bytes.Buffer
	write := func(data []byte) error {
		if len(data) > maxBatchBytes-output.Len() {
			return ErrBatchTooLarge
		}
		_, err := output.Write(data)
		return err
	}
	enqueuedAt, err := json.Marshal(batch.EnqueuedAt)
	if err != nil {
		return nil, err
	}
	if err := write([]byte(`{"enqueued_at":`)); err != nil {
		return nil, err
	}
	if err := write(enqueuedAt); err != nil {
		return nil, err
	}
	if err := write([]byte(`,"samples":[`)); err != nil {
		return nil, err
	}
	for i, sample := range batch.Samples {
		if i > 0 {
			if err := write([]byte{','}); err != nil {
				return nil, err
			}
		}
		encoded, err := json.Marshal(sample)
		if err != nil {
			return nil, err
		}
		if err := write(encoded); err != nil {
			return nil, err
		}
	}
	if err := write([]byte(`]}`)); err != nil {
		return nil, err
	}
	return output.Bytes(), nil
}

func validateRecord(batch record) error {
	if batch.EnqueuedAt.IsZero() || len(batch.Samples) == 0 || series.ValidateSamples(batch.Samples) != nil {
		return errors.New("invalid metric queue record contents")
	}
	return nil
}

func (q *Queue) Write(ctx context.Context, samples []series.Sample) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := series.ValidateSamples(samples); err != nil {
		return err
	}
	if len(samples) == 0 {
		return nil
	}
	enqueuedAt := time.Now().UTC()
	data, err := encodeRecord(record{EnqueuedAt: enqueuedAt, Samples: samples})
	if err != nil {
		if errors.Is(err, ErrBatchTooLarge) {
			return ErrBatchTooLarge
		}
		return errors.New("metric batch cannot be encoded")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.lockFile == nil {
		return errors.New("metric queue is closed")
	}
	if q.uncertain {
		return ErrUncertain
	}
	if q.pendingBytes+int64(len(data)) > q.capacity || len(q.entries) >= maxBatches {
		if q.dropped < ^uint64(0) {
			q.dropped++
		}
		if err := q.persistDroppedLocked(); err != nil {
			q.uncertain = true
			q.lastError = true
			q.persistDropUncertaintyLocked()
			select {
			case q.notify <- struct{}{}:
			default:
			}
			return ErrUncertain
		}
		return ErrFull
	}
	if q.nextSequence == 0 || q.nextSequence == ^uint64(0) {
		return errors.New("metric queue sequence exhausted")
	}
	name := fmt.Sprintf("%020d.batch", q.nextSequence)
	q.nextSequence++
	tmp, err := os.CreateTemp(q.dir, ".tmp-")
	if err != nil {
		return errors.New("metric queue record cannot be created")
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = tmp.Close(); _ = os.Remove(tmpName) }
	if err := tmp.Chmod(0600); err != nil {
		cleanup()
		return errors.New("metric queue record permissions unavailable")
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return errors.New("metric queue record cannot be written")
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return errors.New("metric queue record cannot be synced")
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return errors.New("metric queue record cannot be closed")
	}
	path := filepath.Join(q.dir, name)
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return errors.New("metric queue record cannot be committed")
	}
	q.entries = append(q.entries, entry{name: name, size: int64(len(data)), enqueuedAt: enqueuedAt})
	q.pendingBytes += int64(len(data))
	if err := q.syncDir(q.dir); err != nil {
		q.uncertain = true
		q.lastError = true
		q.persistUncertaintyLocked(uncertaintyMarker)
		select {
		case q.notify <- struct{}{}:
		default:
		}
		return fmt.Errorf("metric queue directory sync failed after enqueue: %w", ErrUncertain)
	}
	select {
	case q.notify <- struct{}{}:
	default:
	}
	return nil
}

func (q *Queue) persistDroppedLocked() error {
	var data [8]byte
	binary.BigEndian.PutUint64(data[:], q.dropped)
	tmp, err := os.CreateTemp(q.dir, ".tmp-")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = tmp.Close(); _ = os.Remove(tmpName) }
	if err := tmp.Chmod(0600); err != nil {
		cleanup()
		return err
	}
	if n, err := tmp.Write(data[:]); err != nil || n != len(data) {
		cleanup()
		if err != nil {
			return err
		}
		return io.ErrShortWrite
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, filepath.Join(q.dir, ".dropped")); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return q.syncDir(q.dir)
}

func (q *Queue) persistDropUncertaintyLocked() {
	q.persistUncertaintyLocked(uncertaintyMarker)
}

func (q *Queue) persistUncertaintyLocked(marker string) {
	tmp, err := os.CreateTemp(q.dir, ".tmp-uncertain-")
	if err != nil {
		return
	}
	tmpName := tmp.Name()
	if tmp.Chmod(0600) != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return
	}
	if n, writeErr := io.WriteString(tmp, marker); writeErr != nil || n != len(marker) {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return
	}
	if tmp.Sync() != nil || tmp.Close() != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return
	}
	if os.Rename(tmpName, filepath.Join(q.dir, ".uncertain")) != nil {
		_ = os.Remove(tmpName)
		return
	}
	// This is a best-effort recovery barrier. The original directory sync
	// already failed, so a failed second sync must not hide that uncertainty
	// from the live process or replace the original Write error.
	_ = q.syncDir(q.dir)
}

func (q *Queue) Run(ctx context.Context) error {
	q.mu.Lock()
	if q.running {
		q.mu.Unlock()
		return errors.New("metric queue worker already running")
	}
	if q.lockFile == nil {
		q.mu.Unlock()
		return errors.New("metric queue is closed")
	}
	if q.uncertain {
		q.mu.Unlock()
		return ErrUncertain
	}
	q.running = true
	q.mu.Unlock()
	defer func() { q.mu.Lock(); q.running = false; q.mu.Unlock() }()
	backoff := 100 * time.Millisecond
	for {
		batch, item, ok, err := q.peek()
		if err != nil {
			q.recordDeliveryError()
			return err
		}
		if !ok {
			select {
			case <-ctx.Done():
				return nil
			case <-q.notify:
				continue
			}
		}
		if err := q.downstream.Write(ctx, batch); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			q.recordDeliveryError()
			q.mu.Lock()
			q.retries++
			q.mu.Unlock()
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				if !timer.Stop() {
					<-timer.C
				}
				return nil
			case <-timer.C:
			}
			backoff = min(backoff*2, time.Minute)
			continue
		}
		if err := q.ack(item); err != nil {
			return err
		}
		backoff = 100 * time.Millisecond
	}
}

func (q *Queue) peek() ([]series.Sample, entry, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.uncertain {
		return nil, entry{}, false, ErrUncertain
	}
	if len(q.entries) == 0 {
		return nil, entry{}, false, nil
	}
	item := q.entries[0]
	data, err := readQueueFile(filepath.Join(q.dir, item.name), maxBatchBytes)
	if err != nil {
		return nil, entry{}, false, errors.New("metric queue record disappeared")
	}
	batch, err := decodeRecord(data)
	if err != nil || validateRecord(batch) != nil {
		return nil, entry{}, false, errors.New("metric queue record became corrupt")
	}
	return batch.Samples, item, true, nil
}

func (q *Queue) ack(item entry) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.entries) == 0 || q.entries[0].name != item.name {
		return errors.New("metric queue order changed during acknowledgement")
	}
	if err := os.Remove(filepath.Join(q.dir, item.name)); err != nil {
		q.uncertain = true
		q.lastError = true
		q.persistUncertaintyLocked(uncertaintyMarker)
		return errors.New("metric queue acknowledgement is uncertain")
	}
	if err := q.syncDir(q.dir); err != nil {
		q.uncertain = true
		q.lastError = true
		q.persistUncertaintyLocked(uncertaintyMarker)
		return errors.New("metric queue acknowledgement durability is uncertain")
	}
	q.entries = q.entries[1:]
	q.pendingBytes -= item.size
	if q.nextSequence == 0 && len(q.entries) == 0 {
		q.nextSequence = 1
	}
	q.lastError = false
	q.lastSuccess = time.Now().UTC()
	return nil
}

func (q *Queue) recordDeliveryError() { q.mu.Lock(); q.lastError = true; q.mu.Unlock() }

func (q *Queue) Status() Status {
	q.mu.Lock()
	defer q.mu.Unlock()
	oldestAge := int64(0)
	if len(q.entries) > 0 {
		oldestAge = max(int64(0), time.Since(q.entries[0].enqueuedAt).Milliseconds())
	}
	return Status{PendingBatches: len(q.entries), PendingBytes: q.pendingBytes, CapacityBytes: q.capacity, DroppedBatches: q.dropped, Retries: q.retries, OldestAgeMS: oldestAge, LastDeliveryError: q.lastError, LastSuccess: q.lastSuccess, Uncertain: q.uncertain}
}

func (q *Queue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.running {
		return errors.New("metric queue worker is still running")
	}
	if q.lockFile == nil {
		return nil
	}
	_ = syscall.Flock(int(q.lockFile.Fd()), syscall.LOCK_UN)
	err := q.lockFile.Close()
	q.lockFile = nil
	return err
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
