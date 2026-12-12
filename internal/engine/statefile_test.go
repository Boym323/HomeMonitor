package engine

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestCheckpointDirectorySyncFailureIsNotReportedAsDurable(t *testing.T) {
	dir, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	for _, unsupported := range []error{syscall.EINVAL, syscall.ENOTSUP} {
		t.Run(unsupported.Error(), func(t *testing.T) {
			err := syncCheckpointDirectoryHandle(dir, func(*os.File) error { return unsupported })
			if err == nil {
				t.Fatalf("directory sync error %v was reported as durable", unsupported)
			}
			if !errors.Is(err, unsupported) {
				t.Fatalf("directory sync error=%v, want %v", err, unsupported)
			}
		})
	}
}

func TestFileStateStoreRoundTripsPrivateCheckpoint(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := NewFileStateStore(filepath.Join(dir, "scheduler-state.json"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	want := Checkpoint{Version: 1, SavedAt: now, Tasks: []TaskCheckpoint{{ID: "sensor", ConfigFingerprint: "synthetic-v1", NextRun: now.Add(time.Minute), Backoff: 30 * time.Second, Status: Status{Failures: 2, MissedRuns: 1}}}}
	if err := store.Save(want); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(store.Path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("checkpoint mode=%#o want 0600", info.Mode().Perm())
	}
	got, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Tasks) != 1 || got.Tasks[0].ID != want.Tasks[0].ID || got.Tasks[0].ConfigFingerprint != want.Tasks[0].ConfigFingerprint || !got.Tasks[0].NextRun.Equal(want.Tasks[0].NextRun) || got.Tasks[0].Backoff != want.Tasks[0].Backoff || got.Tasks[0].Status.Failures != 2 {
		t.Fatalf("checkpoint=%+v want %+v", got, want)
	}
}

func TestNewFileStateStoreRejectsSymlinkedAncestor(t *testing.T) {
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
	if _, err := NewFileStateStore(filepath.Join(link, "private", "scheduler-state.json")); err == nil {
		t.Fatal("accepted checkpoint path beneath a symlinked ancestor")
	}
}

func TestFileStateStoreRejectsCorruptAndInsecureCheckpoint(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "scheduler-state.json")
	store, err := NewFileStateStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(`{"version":1,"saved_at":"bad","tasks":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load(); err == nil {
		t.Fatal("accepted corrupt checkpoint")
	}
	if err := os.WriteFile(path, []byte(`{}`), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load(); err == nil {
		t.Fatal("accepted group/world-readable checkpoint")
	}
}

func TestFileStateStoreRejectsPathReplacementBeforeOpen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "scheduler-state.json")
	store, err := NewFileStateStore(path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	if err := store.Save(Checkpoint{Version: 1, SavedAt: now}); err != nil {
		t.Fatal(err)
	}
	external := filepath.Join(t.TempDir(), "external-checkpoint.json")
	if err := os.WriteFile(external, []byte(`{"version":1,"saved_at":"2026-12-11T12:00:00Z","tasks":[]}`), 0600); err != nil {
		t.Fatal(err)
	}
	openAfterReplacement := func(name string) (*os.File, error) {
		if err := os.Remove(name); err != nil {
			return nil, err
		}
		if err := os.Symlink(external, name); err != nil {
			return nil, err
		}
		return os.Open(name)
	}
	if _, err := store.load(openAfterReplacement); err == nil {
		t.Fatal("accepted checkpoint path replaced with a symlink between inspection and open")
	}
}

func TestOpenCheckpointFileDoesNotFollowSymlinks(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "external.json")
	if err := os.WriteFile(target, []byte(`{"synthetic":true}`), 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "checkpoint.json")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	file, err := openCheckpointFile(link)
	if err == nil {
		_ = file.Close()
		t.Fatal("checkpoint open followed a symlink")
	}
}
