package alerts

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

type blockingJournalReader struct {
	file    *os.File
	started chan struct{}
	release chan struct{}
	blocked bool
}

func (r *blockingJournalReader) Read(p []byte) (int, error) {
	if !r.blocked {
		r.blocked = true
		close(r.started)
		<-r.release
	}
	return r.file.Read(p)
}

func (r *blockingJournalReader) Close() error { return r.file.Close() }

func (r *blockingJournalReader) Stat() (os.FileInfo, error) { return r.file.Stat() }

func TestReadRecentDoesNotHoldJournalLockWhileScanning(t *testing.T) {
	path := filepath.Join(t.TempDir(), "incidents.jsonl")
	journal, err := NewFileJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	event := Event{At: time.Now().UTC(), Action: "opened", Incident: Incident{ID: "synthetic"}}
	if err := journal.Append(event); err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	journal.openRead = func(path string) (journalReadFile, error) {
		file, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		return &blockingJournalReader{file: file, started: started, release: release}, nil
	}
	type readResult struct {
		events []Event
		err    error
	}
	readDone := make(chan readResult, 1)
	go func() {
		events, err := journal.ReadRecent(1)
		readDone <- readResult{events: events, err: err}
	}()
	select {
	case <-started:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("journal scan did not start")
	}

	appendDone := make(chan error, 1)
	go func() {
		appendDone <- journal.Append(Event{At: event.At.Add(time.Second), Action: "resolved", Incident: event.Incident})
	}()
	select {
	case err := <-appendDone:
		if err != nil {
			close(release)
			t.Fatalf("append failed during history scan: %v", err)
		}
	case <-time.After(time.Second):
		close(release)
		<-readDone
		err := <-appendDone
		if err != nil {
			t.Fatalf("append failed after releasing history scan: %v", err)
		}
		t.Fatal("journal append waited for the full history scan")
	}
	close(release)
	select {
	case result := <-readDone:
		if result.err != nil {
			t.Fatalf("history scan failed: %v", result.err)
		}
		if len(result.events) != 1 || result.events[0].Action != "opened" {
			t.Fatalf("history scan did not honor its open-time snapshot: %+v", result.events)
		}
	case <-time.After(time.Second):
		t.Fatal("history scan did not finish after release")
	}
}
