package alerts

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

const maxJournalBytes = 16 << 20

// FileJournal stores bounded newline-delimited events with owner-only access.
type FileJournal struct {
	mu   sync.Mutex
	path string
}

func NewFileJournal(path string) (*FileJournal, error) {
	if path == "" || !filepath.IsAbs(path) || strings.Contains(path, "\x00") {
		return nil, errors.New("journal path must be absolute")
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
	return &FileJournal{path: path}, nil
}

func (j *FileJournal) Read() ([]Event, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	f, err := os.Open(j.path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxJournalBytes {
		return nil, errors.New("invalid or oversized incident journal")
	}
	out := make([]Event, 0)
	scan := bufio.NewScanner(io.LimitReader(f, maxJournalBytes+1))
	scan.Buffer(make([]byte, 4096), 1<<20)
	for scan.Scan() {
		var e Event
		if err := json.Unmarshal(scan.Bytes(), &e); err != nil {
			return nil, errors.New("invalid incident journal record")
		}
		out = append(out, e)
		if len(out) > 100000 {
			return nil, errors.New("incident journal event limit exceeded")
		}
	}
	if err := scan.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (j *FileJournal) Append(e Event) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if len(data) > 1<<20 {
		return errors.New("incident event too large")
	}
	flags := os.O_WRONLY | os.O_APPEND | os.O_CREATE
	if info, err := os.Lstat(j.path); err == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("journal must be a regular file")
		}
		if info.Size()+int64(len(data)) > maxJournalBytes {
			return errors.New("incident journal size limit exceeded")
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	f, err := os.OpenFile(j.path, flags, 0600)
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
	return f.Sync()
}
