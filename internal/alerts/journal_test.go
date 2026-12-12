package alerts

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type blockingJournalReader struct {
	file    *os.File
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (r *blockingJournalReader) Read(p []byte) (int, error) {
	r.once.Do(func() {
		close(r.started)
		<-r.release
	})
	return r.file.Read(p)
}

func (r *blockingJournalReader) ReadAt(p []byte, offset int64) (int, error) {
	r.once.Do(func() {
		close(r.started)
		<-r.release
	})
	return r.file.ReadAt(p, offset)
}

func (r *blockingJournalReader) Close() error { return r.file.Close() }

func (r *blockingJournalReader) Stat() (os.FileInfo, error) { return r.file.Stat() }

type countingJournalReader struct {
	*os.File
	readBytes int64
}

func (r *countingJournalReader) Read(p []byte) (int, error) {
	n, err := r.File.Read(p)
	r.readBytes += int64(n)
	return n, err
}

func (r *countingJournalReader) ReadAt(p []byte, offset int64) (int, error) {
	n, err := r.File.ReadAt(p, offset)
	r.readBytes += int64(n)
	return n, err
}

func TestReadRecentReadsOnlyRequestedTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "incidents.jsonl")
	journal, err := NewFileJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	event := Event{At: time.Now().UTC(), Action: "opened", Incident: Incident{ID: "synthetic"}}
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10_000; i++ {
		event.Incident.ID = fmt.Sprintf("synthetic-%05d", i)
		line, err := json.Marshal(event)
		if err != nil {
			file.Close()
			t.Fatal(err)
		}
		line = append(line, '\n')
		if _, err := file.Write(line); err != nil {
			file.Close()
			t.Fatal(err)
		}
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	var measured *countingJournalReader
	journal.openRead = func(path string) (journalReadFile, error) {
		file, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		measured = &countingJournalReader{File: file}
		return measured, nil
	}
	events, err := journal.ReadRecent(1)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Incident.ID != "synthetic-09999" {
		t.Fatalf("unexpected recent event: %+v", events)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if measured.readBytes >= info.Size()/2 {
		t.Fatalf("ReadRecent scanned most of the journal for a single event: read %d of %d bytes", measured.readBytes, info.Size())
	}
}

func TestOpenJournalFileDoesNotFollowSymlinks(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.jsonl")
	if err := os.WriteFile(target, []byte("synthetic\n"), 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "journal.jsonl")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	file, err := openJournalFile(link, os.O_RDONLY, 0)
	if err == nil {
		_ = file.Close()
		t.Fatal("journal open followed a symlink")
	}
}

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
