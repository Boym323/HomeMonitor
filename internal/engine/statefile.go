package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const maxCheckpointBytes = 256 << 10

// SchedulerStateSchemaVersion identifies the persisted scheduler checkpoint format.
const SchedulerStateSchemaVersion = 1

type TaskCheckpoint struct {
	ID                string        `json:"id"`
	ConfigFingerprint string        `json:"config_fingerprint"`
	NextRun           time.Time     `json:"next_run"`
	Backoff           time.Duration `json:"backoff_ns"`
	Status            Status        `json:"status"`
}

type Checkpoint struct {
	Version int              `json:"version"`
	SavedAt time.Time        `json:"saved_at"`
	Tasks   []TaskCheckpoint `json:"tasks"`
}

func (c Checkpoint) Task(id string) (TaskCheckpoint, bool) {
	if c.Version != 1 {
		return TaskCheckpoint{}, false
	}
	for _, task := range c.Tasks {
		if task.ID == id {
			return task, true
		}
	}
	return TaskCheckpoint{}, false
}

type StateStore interface {
	Load() (Checkpoint, error)
	Save(Checkpoint) error
}

type FileStateStore struct{ Path string }

func NewFileStateStore(path string) (*FileStateStore, error) {
	if path == "" || !filepath.IsAbs(path) || strings.ContainsRune(path, '\x00') {
		return nil, errors.New("scheduler state path must be absolute")
	}
	parent := filepath.Dir(path)
	info, err := os.Lstat(parent)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 || hasSymlinkAncestor(parent) {
		return nil, errors.New("scheduler state directory must be private")
	}
	return &FileStateStore{Path: path}, nil
}

func hasSymlinkAncestor(path string) bool {
	for current := filepath.Clean(path); ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if err != nil || info.Mode()&os.ModeSymlink != 0 {
			return true
		}
		parent := filepath.Dir(current)
		if parent == current {
			return false
		}
	}
}

func (f *FileStateStore) Load() (Checkpoint, error) {
	return f.load(openCheckpointFile)
}

func openCheckpointFile(path string) (*os.File, error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

func (f *FileStateStore) load(openFile func(string) (*os.File, error)) (Checkpoint, error) {
	info, err := os.Lstat(f.Path)
	if os.IsNotExist(err) {
		return Checkpoint{Version: SchedulerStateSchemaVersion}, nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 || info.Size() > maxCheckpointBytes {
		return Checkpoint{}, errors.New("scheduler checkpoint file is unsafe")
	}
	file, err := openFile(f.Path)
	if err != nil {
		return Checkpoint{}, errors.New("scheduler checkpoint cannot be opened")
	}
	defer file.Close()
	openedInfo, err := file.Stat()
	if err != nil || !sameCheckpointSnapshot(info, openedInfo) {
		return Checkpoint{}, errors.New("scheduler checkpoint changed while being opened")
	}
	currentInfo, err := os.Lstat(f.Path)
	if err != nil || !sameCheckpointSnapshot(info, currentInfo) {
		return Checkpoint{}, errors.New("scheduler checkpoint path changed while being opened")
	}
	data, err := io.ReadAll(io.LimitReader(file, maxCheckpointBytes+1))
	if err != nil || len(data) > maxCheckpointBytes {
		return Checkpoint{}, errors.New("scheduler checkpoint cannot be read")
	}
	afterInfo, err := file.Stat()
	if err != nil || !sameCheckpointSnapshot(openedInfo, afterInfo) {
		return Checkpoint{}, errors.New("scheduler checkpoint changed while being read")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var checkpoint Checkpoint
	if err := decoder.Decode(&checkpoint); err != nil {
		return Checkpoint{}, errors.New("scheduler checkpoint is invalid")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return Checkpoint{}, errors.New("scheduler checkpoint has trailing data")
	}
	if err := validateCheckpoint(checkpoint); err != nil {
		return Checkpoint{}, err
	}
	return checkpoint, nil
}

func sameCheckpointSnapshot(before, after os.FileInfo) bool {
	return before != nil && after != nil && before.Mode().IsRegular() && after.Mode().IsRegular() &&
		before.Mode().Perm()&0077 == 0 && after.Mode().Perm()&0077 == 0 && os.SameFile(before, after) &&
		before.Size() == after.Size() && before.Mode() == after.Mode() && before.ModTime().Equal(after.ModTime())
}

func (f *FileStateStore) Save(checkpoint Checkpoint) error {
	if err := validateCheckpoint(checkpoint); err != nil {
		return err
	}
	if info, err := os.Lstat(f.Path); err == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0077 != 0 {
			return errors.New("scheduler checkpoint target is unsafe")
		}
	} else if !os.IsNotExist(err) {
		return errors.New("scheduler checkpoint target cannot be inspected")
	}
	data, err := json.Marshal(checkpoint)
	if err != nil || len(data) > maxCheckpointBytes {
		return errors.New("scheduler checkpoint exceeds its limit")
	}
	tmp, err := os.CreateTemp(filepath.Dir(f.Path), ".scheduler-state-")
	if err != nil {
		return errors.New("scheduler checkpoint temporary file unavailable")
	}
	tmpName := tmp.Name()
	cleanup := func() { _ = tmp.Close(); _ = os.Remove(tmpName) }
	if err := tmp.Chmod(0600); err != nil {
		cleanup()
		return errors.New("scheduler checkpoint permissions unavailable")
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return errors.New("scheduler checkpoint cannot be written")
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return errors.New("scheduler checkpoint cannot be synced")
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return errors.New("scheduler checkpoint cannot be closed")
	}
	if err := os.Rename(tmpName, f.Path); err != nil {
		_ = os.Remove(tmpName)
		return errors.New("scheduler checkpoint cannot be committed")
	}
	if err := syncCheckpointDirectory(filepath.Dir(f.Path)); err != nil {
		return errors.New("scheduler checkpoint directory sync failed")
	}
	return nil
}

func syncCheckpointDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return syncCheckpointDirectoryHandle(dir, func(file *os.File) error { return file.Sync() })
}

func syncCheckpointDirectoryHandle(dir *os.File, syncFile func(*os.File) error) error {
	if err := syncFile(dir); err != nil {
		return err
	}
	return nil
}

func validateCheckpoint(checkpoint Checkpoint) error {
	if checkpoint.Version != SchedulerStateSchemaVersion || checkpoint.SavedAt.IsZero() || len(checkpoint.Tasks) > 512 {
		return errors.New("scheduler checkpoint version or size is invalid")
	}
	seen := make(map[string]bool, len(checkpoint.Tasks))
	for _, task := range checkpoint.Tasks {
		delta := task.NextRun.Sub(checkpoint.SavedAt)
		if !moduleName.MatchString(task.ID) || seen[task.ID] || len(task.ConfigFingerprint) > 128 || task.NextRun.IsZero() || delta < -24*time.Hour || delta > 25*time.Hour || task.Backoff < time.Second || task.Backoff > 24*time.Hour || task.Status.QueueLagMS < 0 || task.Status.SampleCount < 0 {
			return errors.New("scheduler checkpoint task is invalid")
		}
		seen[task.ID] = true
	}
	return nil
}
