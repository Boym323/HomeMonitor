package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Boym323/HomeMonitor/internal/config"
	"github.com/Boym323/HomeMonitor/internal/engine"
	"github.com/Boym323/HomeMonitor/internal/series"
)

type adminDiscardSink struct{}

func (adminDiscardSink) Write(context.Context, []series.Sample) error { return nil }

func TestPollerAdminSaveIsValidatedAndAtomicAtSchedulerBoundary(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "collectors.yaml")
	initial := "collectors:\n  - id: self-process\n    module: self\n    target: home-monitor\n    interval: 30s\n    timeout: 5s\n"
	if err := os.WriteFile(path, []byte(initial), 0600); err != nil {
		t.Fatal(err)
	}
	inventory, err := config.Load(bytes.NewReader([]byte(initial)))
	if err != nil {
		t.Fatal(err)
	}
	tasks, err := buildTasks(inventory)
	if err != nil {
		t.Fatal(err)
	}
	scheduler := &engine.Scheduler{Tasks: tasks, Sink: adminDiscardSink{}, Workers: 1}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- scheduler.Run(ctx) }()
	deadline := time.Now().Add(time.Second)
	for !scheduler.IsRunning() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !scheduler.IsRunning() {
		cancel()
		<-done
		t.Fatal("scheduler did not start")
	}
	admin := &pollerAdmin{path: path, scheduler: scheduler}
	current, err := canonicalInventory(path)
	if err != nil {
		cancel()
		<-done
		t.Fatal(err)
	}
	updated := "collectors:\n  - id: self-process\n    module: self\n    target: home-monitor\n    interval: 60s\n    timeout: 5s\n"
	if err := admin.SaveConfig(context.Background(), []byte(updated), digestConfig(current)); err != nil {
		cancel()
		<-done
		t.Fatalf("valid config save failed: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := config.Load(bytes.NewReader(data))
	if err != nil || time.Duration(saved.Collectors[0].Interval) != 60*time.Second {
		t.Fatalf("saved config is invalid or stale: %+v, %v", saved, err)
	}
	stale := "collectors:\n  - id: self-process\n    module: self\n    target: home-monitor\n    interval: 90s\n    timeout: 5s\n"
	if err := admin.SaveConfig(context.Background(), []byte(stale), digestConfig(current)); !errors.Is(err, config.ErrVersionConflict) {
		t.Fatalf("stale config save error=%v, want version conflict", err)
	}
	data, err = os.ReadFile(path)
	if err != nil || string(data) == stale {
		t.Fatalf("stale save overwrote the latest config: err=%v", err)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("saved config permissions are unsafe: info=%v err=%v", info, err)
	}
}

func TestPollerAdminRejectsInvalidConfigWithoutReplacingLastValidFile(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "collectors.yaml")
	initial := []byte("collectors:\n  - id: self-process\n    module: self\n    target: home-monitor\n    interval: 30s\n    timeout: 5s\n")
	if err := os.WriteFile(path, initial, 0600); err != nil {
		t.Fatal(err)
	}
	admin := &pollerAdmin{path: path}
	invalid := []byte("collectors:\n  - id: invalid\n    module: unsupported\n    target: synthetic\n    interval: 1s\n    timeout: 3s\n")
	current, err := canonicalInventory(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := admin.SaveConfig(context.Background(), invalid, digestConfig(current)); err == nil {
		t.Fatal("invalid configuration was accepted")
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != string(initial) {
		t.Fatalf("last valid config changed: got=%q err=%v", got, err)
	}
}

func TestDisabledCollectorIsNotScheduled(t *testing.T) {
	input := []byte("collectors:\n  - id: synthetic-http\n    module: http_json\n    target: synthetic-device\n    endpoint: https://example.invalid/metrics.json\n    enabled: false\n    metrics:\n      - name: synthetic_value\n        unit: count\n        kind: gauge\n        path: value\n    interval: 30s\n    timeout: 5s\n")
	admin := &pollerAdmin{}
	_, tasks, err := admin.parseAndBuild(context.Background(), input, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 1 || tasks[0].ID != "self-process" {
		t.Fatalf("disabled external collector remained scheduled: %+v", tasks)
	}
}

func TestPollerAdminConnectionTestUsesTargetCIDRPolicy(t *testing.T) {
	t.Setenv("HOMEMONITOR_ALLOWED_TARGET_CIDRS", "127.0.0.0/8")
	t.Setenv("HOMEMONITOR_ALLOW_LOOPBACK_TARGETS", "true")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"value":42}`))
	}))
	defer server.Close()
	input := fmt.Sprintf("collectors:\n  - id: synthetic-http\n    module: http_json\n    target: synthetic-device\n    endpoint: %s\n    metrics:\n      - name: synthetic_value\n        unit: count\n        kind: gauge\n        path: value\n    interval: 30s\n    timeout: 5s\n", server.URL)
	admin := &pollerAdmin{}
	if err := admin.TestConfig(context.Background(), []byte(input), "synthetic-http"); err != nil {
		t.Fatalf("synthetic connection test failed: %v", err)
	}
	t.Setenv("HOMEMONITOR_ALLOWED_TARGET_CIDRS", "192.0.2.0/24")
	t.Setenv("HOMEMONITOR_ALLOW_LOOPBACK_TARGETS", "")
	if err := admin.TestConfig(context.Background(), []byte(input), "synthetic-http"); err == nil {
		t.Fatal("connection test accepted a destination outside the configured CIDR")
	}
}
