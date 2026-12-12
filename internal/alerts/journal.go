package alerts

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
)

const maxJournalBytes = 16 << 20

// JournalSchemaVersion is bumped when persisted incident-event compatibility breaks.
const JournalSchemaVersion = 1

// FileJournal stores bounded newline-delimited events with owner-only access.
type FileJournal struct {
	mu       sync.Mutex
	path     string
	maxBytes int64
	openRead func(string) (journalReadFile, error)
	syncFile func(*os.File) error
}

type journalReadFile interface {
	io.Reader
	io.ReaderAt
	io.Closer
	Stat() (os.FileInfo, error)
}

func NewFileJournal(path string) (*FileJournal, error) {
	if path == "" || !filepath.IsAbs(path) || strings.Contains(path, "\x00") {
		return nil, errors.New("journal path must be absolute")
	}
	if hasSymlinkComponent(path) {
		return nil, errors.New("journal path contains a symlink or cannot be inspected")
	}
	info, err := os.Lstat(path)
	if err == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return nil, errors.New("journal must be a regular file")
		}
		if info.Size() > maxJournalBytes {
			return nil, errors.New("incident journal size limit exceeded")
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	return &FileJournal{path: path, maxBytes: maxJournalBytes, openRead: func(path string) (journalReadFile, error) {
		return openJournalFile(path, syscall.O_RDONLY, 0)
	}}, nil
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

// openJournalFile pins the path to a regular file without following a symlink.
// The Lstat checks at call sites provide clearer errors; O_NOFOLLOW closes the
// race between those checks and opening the path.
func openJournalFile(path string, flags int, perm uint32) (*os.File, error) {
	fd, err := syscall.Open(path, flags|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, perm)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

func (j *FileJournal) Read() ([]Event, error) {
	return j.readRecent(0)
}

func (j *FileJournal) ReadRecent(limit int) ([]Event, error) {
	if limit < 1 || limit > 1000 {
		return nil, errors.New("journal recent limit must be 1..1000")
	}
	return j.readRecent(limit)
}

func (j *FileJournal) readRecent(limit int) ([]Event, error) {
	j.mu.Lock()
	if err := j.recoverTailLocked(); err != nil {
		j.mu.Unlock()
		return nil, err
	}
	openRead := j.openRead
	if openRead == nil {
		openRead = func(path string) (journalReadFile, error) { return openJournalFile(path, syscall.O_RDONLY, 0) }
	}
	f, err := openRead(j.path)
	if os.IsNotExist(err) {
		j.mu.Unlock()
		return nil, nil
	}
	if err != nil {
		j.mu.Unlock()
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		j.mu.Unlock()
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > j.maxBytes {
		_ = f.Close()
		j.mu.Unlock()
		return nil, errors.New("invalid or oversized incident journal")
	}
	// Appends and compactions also take mu. Opening and statting under the
	// lock gives this scan a stable byte boundary; the descriptor remains valid
	// across compaction's atomic rename, and the bounded reader excludes later
	// appends after the lock is released.
	snapshotSize := info.Size()
	j.mu.Unlock()
	defer f.Close()
	start := int64(0)
	if limit > 0 {
		start, err = recentJournalStart(f, snapshotSize, limit)
		if err != nil {
			return nil, err
		}
	}
	out := make([]Event, 0)
	next, seen := 0, 0
	scan := bufio.NewScanner(io.NewSectionReader(f, start, snapshotSize-start))
	scan.Buffer(make([]byte, 4096), 1<<20)
	for scan.Scan() {
		var e Event
		if err := json.Unmarshal(scan.Bytes(), &e); err != nil {
			return nil, errors.New("invalid incident journal record")
		}
		seen++
		if limit > 0 && len(out) == limit {
			out[next] = e
			next = (next + 1) % limit
		} else {
			out = append(out, e)
		}
		if seen > 100000 {
			return nil, errors.New("incident journal event limit exceeded")
		}
	}
	if err := scan.Err(); err != nil {
		return nil, err
	}
	if limit > 0 && len(out) == limit && next > 0 {
		out = append(out[next:], out[:next]...)
	}
	return out, nil
}

// recoverTailLocked truncates only an unterminated final record. An append
// interrupted before its newline is not a committed journal event; completed
// lines remain intact and are still validated by the normal replay path.
func (j *FileJournal) recoverTailLocked() error {
	f, err := openJournalFile(j.path, syscall.O_RDWR, 0)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > j.maxBytes {
		return errors.New("invalid or oversized incident journal")
	}
	if info.Size() == 0 {
		return nil
	}
	var last [1]byte
	if _, err := f.ReadAt(last[:], info.Size()-1); err != nil {
		return err
	}
	if last[0] == '\n' {
		return nil
	}
	const scanBlock = 32 * 1024
	for end := info.Size(); end > 0; {
		start := end - scanBlock
		if start < 0 {
			start = 0
		}
		chunk := make([]byte, end-start)
		n, readErr := f.ReadAt(chunk, start)
		if readErr != nil && readErr != io.EOF {
			return readErr
		}
		if offset := bytes.LastIndexByte(chunk[:n], '\n'); offset >= 0 {
			if err := f.Truncate(start + int64(offset) + 1); err != nil {
				return err
			}
			return f.Sync()
		}
		end = start
	}
	if err := f.Truncate(0); err != nil {
		return err
	}
	return f.Sync()
}

func recentJournalStart(file io.ReaderAt, size int64, limit int) (int64, error) {
	if size <= 0 || limit <= 0 {
		return 0, nil
	}
	const scanBlock = 32 * 1024
	remaining := limit
	for end := size; end > 0; {
		start := end - scanBlock
		if start < 0 {
			start = 0
		}
		chunk := make([]byte, end-start)
		n, err := file.ReadAt(chunk, start)
		if err != nil && err != io.EOF {
			return 0, err
		}
		chunk = chunk[:n]
		for i := len(chunk) - 1; i >= 0; i-- {
			if chunk[i] != '\n' || start+int64(i) == size-1 {
				continue
			}
			remaining--
			if remaining == 0 {
				return start + int64(i) + 1, nil
			}
		}
		end = start
	}
	return 0, nil
}

func (j *FileJournal) Append(e Event) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.recoverTailLocked(); err != nil {
		return err
	}
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if len(data) > 1<<20 {
		return errors.New("incident event too large")
	}
	flags := syscall.O_WRONLY | syscall.O_APPEND | syscall.O_CREAT
	info, statErr := os.Lstat(j.path)
	if statErr == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("journal must be a regular file")
		}
	} else if !os.IsNotExist(statErr) {
		return statErr
	}
	if info == nil || info.Size()+int64(len(data)) > j.maxBytes {
		if err := j.compactAndAppend(data); err != nil {
			return err
		}
		return nil
	}
	f, err := openJournalFile(j.path, flags, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Chmod(0600); err != nil {
		return err
	}
	n, err := f.Write(data)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	if j.syncFile != nil {
		return j.syncFile(f)
	}
	return f.Sync()
}

// compactAndAppend atomically retains just the event needed to replay each
// currently active incident, then appends the requested transition.
func (j *FileJournal) compactAndAppend(next []byte) error {
	var events []Event
	f, err := openJournalFile(j.path, syscall.O_RDONLY, 0)
	if err == nil {
		scan := bufio.NewScanner(io.LimitReader(f, j.maxBytes+1))
		scan.Buffer(make([]byte, 4096), 1<<20)
		for scan.Scan() {
			var e Event
			if err := json.Unmarshal(scan.Bytes(), &e); err != nil {
				f.Close()
				return errors.New("invalid incident journal record")
			}
			events = append(events, e)
			if len(events) > 100000 {
				f.Close()
				return errors.New("incident journal event limit exceeded")
			}
		}
		scanErr := scan.Err()
		closeErr := f.Close()
		if scanErr != nil {
			return scanErr
		}
		if closeErr != nil {
			return closeErr
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	active := make(map[string]Event)
	for _, e := range events {
		switch e.Action {
		case "opened":
			active[e.Incident.ID] = e
		case "resolved":
			delete(active, e.Incident.ID)
		default:
			return errors.New("invalid incident journal action")
		}
	}
	var incoming Event
	if err := json.Unmarshal(bytes.TrimSpace(next), &incoming); err != nil {
		return err
	}
	if incoming.Action == "resolved" {
		if opened, ok := active[incoming.Incident.ID]; ok {
			active[incoming.Incident.ID] = opened
		}
	} else if incoming.Action != "opened" {
		return errors.New("invalid incident journal action")
	}
	var compacted []byte
	for _, e := range active {
		line, err := json.Marshal(e)
		if err != nil {
			return err
		}
		compacted = append(compacted, line...)
		compacted = append(compacted, '\n')
	}
	compacted = append(compacted, next...)
	if int64(len(compacted)) > j.maxBytes {
		return errors.New("incident journal active set exceeds size limit")
	}
	dir := filepath.Dir(j.path)
	tmp, err := os.CreateTemp(dir, ".incidents-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(compacted); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, j.path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
