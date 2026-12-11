package engine

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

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
