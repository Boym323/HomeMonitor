package main

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestShutdownWaitsForSchedulerAndHTTP(t *testing.T) {
	httpStarted := make(chan struct{})
	httpRelease := make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(httpStarted)
		<-httpRelease
		w.WriteHeader(http.StatusNoContent)
	})}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	clientDone := make(chan struct{})
	go func() {
		defer close(clientDone)
		response, requestErr := http.Get("http://" + listener.Addr().String())
		if requestErr == nil {
			_ = response.Body.Close()
		}
	}()
	select {
	case <-httpStarted:
	case <-time.After(time.Second):
		t.Fatal("HTTP request did not start")
	}

	stopCtx, stop := context.WithCancel(context.Background())
	schedulerDone := make(chan error)
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- shutdownService(server, stop, schedulerDone, 2*time.Second) }()
	select {
	case <-stopCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("shutdown did not cancel the scheduler")
	}
	close(schedulerDone)
	select {
	case err := <-shutdownDone:
		t.Fatalf("shutdown returned before the active HTTP request finished: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(httpRelease)
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("shutdown failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown did not wait for both scheduler and HTTP server")
	}
	select {
	case <-clientDone:
	case <-time.After(time.Second):
		t.Fatal("HTTP client did not finish")
	}
}

func TestShutdownDoesNotReturnBeforeSchedulerStops(t *testing.T) {
	server := &http.Server{}
	stopCtx, stop := context.WithCancel(context.Background())
	schedulerDone := make(chan error)
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- shutdownService(server, stop, schedulerDone, time.Second) }()
	select {
	case <-stopCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("shutdown did not cancel the scheduler")
	}
	select {
	case err := <-shutdownDone:
		t.Fatalf("shutdown returned while the scheduler was still running: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(schedulerDone)
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("shutdown failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdown did not finish after the scheduler stopped")
	}
}

func TestLoadInventoryDefaultsToSelfCollector(t *testing.T) {
	inventory, err := loadInventory("")
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Collectors) != 1 || inventory.Collectors[0].Module != "self" || time.Duration(inventory.Collectors[0].Interval) != 30*time.Second {
		t.Fatalf("unexpected default inventory: %+v", inventory)
	}
}

func TestLoadInventoryErrorsDoNotLeakConfiguredValues(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.yaml")
	data := []byte("collectors:\n  - id: test\n    module: self\n    target: test\n    interval: synthetic-secret-marker\n    timeout: 1s\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	_, err := loadInventory(path)
	if err == nil || strings.Contains(err.Error(), "synthetic-secret-marker") {
		t.Fatalf("configuration value leaked through startup error: %v", err)
	}
}

func TestLoadInventoryAddsSelfAlongsideHTTPJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collectors.yaml")
	data := []byte("collectors:\n  - id: public-json\n    module: http_json\n    target: public-source\n    endpoint: https://example.invalid/metrics.json\n    metrics:\n      - name: example_occupancy\n        unit: persons\n        kind: gauge\n        path: data.occupancy\n    interval: 30s\n    timeout: 5s\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	inventory, err := loadInventory(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Collectors) != 2 || inventory.Collectors[1].Module != "self" {
		t.Fatalf("self collector missing: %+v", inventory)
	}
}

func TestProcessModeDefaultsToCombinedAndRejectsUnknownModes(t *testing.T) {
	for input, want := range map[string]string{"": "all", "all": "all", "api": "api", "poller": "poller"} {
		got, err := processMode(input)
		if err != nil || got != want {
			t.Errorf("processMode(%q)=(%q,%v), want %q", input, got, err, want)
		}
	}
	if _, err := processMode("unknown"); err == nil {
		t.Fatal("accepted unknown process mode")
	}
}
