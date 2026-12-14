package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/Boym323/HomeMonitor/internal/alerts"
	"github.com/Boym323/HomeMonitor/internal/config"
	"github.com/Boym323/HomeMonitor/internal/engine"
	"github.com/Boym323/HomeMonitor/internal/engine/metricqueue"
	"github.com/Boym323/HomeMonitor/internal/series"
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

type checkpointFailingStore struct{}

func (checkpointFailingStore) Load() (engine.Checkpoint, error) { return engine.Checkpoint{}, nil }
func (checkpointFailingStore) Save(engine.Checkpoint) error {
	return errors.New("synthetic checkpoint sync failure")
}

type idleCollector struct{}

func (idleCollector) Collect(context.Context, string) ([]series.Sample, error) { return nil, nil }

type idleSink struct{}

func (idleSink) Write(context.Context, []series.Sample) error { return nil }

type captureSink struct{ batches chan []series.Sample }

func (s captureSink) Write(ctx context.Context, samples []series.Sample) error {
	batch := append([]series.Sample(nil), samples...)
	select {
	case s.batches <- batch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type startupReplayBarrier struct {
	calls   atomic.Uint32
	entered chan struct{}
	release chan struct{}
	newData chan []series.Sample
}

func (s *startupReplayBarrier) Write(ctx context.Context, samples []series.Sample) error {
	copyOfSamples := append([]series.Sample(nil), samples...)
	if s.calls.Add(1) == 1 {
		close(s.entered)
		select {
		case <-s.release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	select {
	case s.newData <- copyOfSamples:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type startupSignalCollector struct {
	started chan struct{}
	sample  series.Sample
}

func (c startupSignalCollector) Collect(context.Context, string) ([]series.Sample, error) {
	close(c.started)
	return []series.Sample{c.sample}, nil
}

func TestSchedulerWaitsForPersistedQueueReplayBeforeFirstCollection(t *testing.T) {
	dataDir := t.TempDir()
	if err := os.Chmod(dataDir, 0700); err != nil {
		t.Fatal(err)
	}
	queueDir := filepath.Join(dataDir, "metric-queue")
	oldSample := series.Sample{Metric: "synthetic_queued", Unit: "count", Kind: series.Gauge,
		Labels: map[string]string{"device": "synthetic-host"}, Time: time.Now().Add(-time.Minute), Value: 1}
	prepared, err := metricqueue.Open(queueDir, 64<<20, idleSink{})
	if err != nil {
		t.Fatal(err)
	}
	if err := prepared.Write(context.Background(), []series.Sample{oldSample}); err != nil {
		t.Fatal(err)
	}
	if err := prepared.Close(); err != nil {
		t.Fatal(err)
	}

	barrier := &startupReplayBarrier{entered: make(chan struct{}), release: make(chan struct{}), newData: make(chan []series.Sample, 1)}
	queue, err := metricqueue.Open(queueDir, 64<<20, barrier)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	queueDone := make(chan error, 1)
	go func() { queueDone <- queue.Run(ctx) }()
	select {
	case <-barrier.entered:
	case <-time.After(time.Second):
		t.Fatal("queue worker did not begin replaying its persisted batch")
	}

	collectionStarted := make(chan struct{})
	newSample := series.Sample{Metric: "synthetic_new", Unit: "count", Kind: series.Gauge,
		Labels: map[string]string{"device": "synthetic-host"}, Time: time.Now(), Value: 2}
	scheduler := &engine.Scheduler{Tasks: []engine.Task{{ID: "synthetic", Target: "synthetic-host", Interval: time.Minute,
		Timeout: time.Second, Collector: startupSignalCollector{started: collectionStarted, sample: newSample}}},
		Sink: queue, Workers: 1}
	schedulerStarted := make(chan struct{})
	schedulerDone := make(chan error, 1)
	go func() { schedulerDone <- runSchedulerAfterQueueDrain(ctx, queue, scheduler, schedulerStarted) }()
	select {
	case <-collectionStarted:
		cancel()
		t.Fatal("scheduler collected new data before persisted replay completed")
	case <-time.After(30 * time.Millisecond):
	}

	close(barrier.release)
	select {
	case <-collectionStarted:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("scheduler did not start after the durable queue drained")
	}
	select {
	case batch := <-barrier.newData:
		if len(batch) != 1 || batch[0].Metric != newSample.Metric || batch[0].Value != newSample.Value {
			cancel()
			t.Fatalf("new scheduled batch was not delivered exactly: %+v", batch)
		}
	case <-time.After(time.Second):
		cancel()
		t.Fatal("new scheduled batch did not reach storage after replay")
	}
	deadline := time.Now().Add(time.Second)
	for queue.Status().PendingBatches > 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if queue.Status().PendingBatches != 0 {
		cancel()
		t.Fatal("new scheduled batch was not acknowledged after storage accepted it")
	}
	cancel()
	for name, done := range map[string]<-chan error{"scheduler": schedulerDone, "queue": queueDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("%s stopped with error: %v", name, err)
			}
		case <-time.After(time.Second):
			t.Errorf("%s did not stop after cancellation", name)
		}
	}
	if status := queue.Status(); status.PendingBatches != 0 || status.DroppedBatches != 0 || status.Uncertain {
		t.Fatalf("startup replay/collection left queue loss or uncertainty: %+v", status)
	}
	if err := queue.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestQuiesceSchedulerReturnsCheckpointFailure(t *testing.T) {
	scheduler := &engine.Scheduler{
		Tasks: []engine.Task{{ID: "synthetic", Target: "synthetic", Interval: time.Minute, Timeout: time.Second, Collector: idleCollector{}}},
		Sink:  idleSink{}, Workers: 1, StateStore: checkpointFailingStore{},
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- scheduler.Run(ctx) }()
	deadline := time.Now().Add(time.Second)
	for {
		err := quiesceScheduler(scheduler)
		if err != nil && strings.Contains(err.Error(), "synthetic checkpoint sync failure") {
			if !strings.Contains(err.Error(), "planned handoff is not checkpointed") {
				t.Fatalf("quiesceScheduler() error = %v, want checkpoint failure", err)
			}
			break
		}
		if err != nil && !strings.Contains(err.Error(), "scheduler is not running") {
			t.Fatalf("quiesceScheduler() error = %v, want checkpoint failure", err)
		}
		if time.Now().After(deadline) {
			t.Fatal("quiesce unexpectedly succeeded despite checkpoint sync failure")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-runDone:
	case <-time.After(time.Second):
		t.Fatal("scheduler did not stop after failed handoff")
	}
}

func TestShutdownCleanupRunsAfterQuiesceFailure(t *testing.T) {
	cleanupRan := false
	err := shutdownAfterQuiesce(&engine.Scheduler{}, func() error {
		cleanupRan = true
		return nil
	})
	if !cleanupRan {
		t.Fatal("shutdown cleanup was skipped after quiesce failed")
	}
	if err == nil || !strings.Contains(err.Error(), "scheduler quiesce failed") {
		t.Fatalf("shutdownAfterQuiesce() error = %v, want quiesce failure", err)
	}
}

func TestShutdownCheckpointsSchedulerBeforeStoppingPoller(t *testing.T) {
	dataDir := t.TempDir()
	if err := os.Chmod(dataDir, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := engine.NewFileStateStore(filepath.Join(dataDir, "scheduler-state.json"))
	if err != nil {
		t.Fatal(err)
	}
	tasks := []engine.Task{{ID: "handoff", Target: "synthetic", Interval: time.Minute, Timeout: time.Second, Collector: idleCollector{}}}
	scheduler := &engine.Scheduler{Tasks: tasks, Sink: idleSink{}, Workers: 1, StateStore: store}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- scheduler.Run(ctx) }()
	stopped := false
	defer func() {
		if !stopped {
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("scheduler did not stop")
			}
		}
	}()
	startDeadline := time.After(time.Second)
	for {
		if err := scheduler.Reload(context.Background(), tasks); err == nil {
			break
		}
		select {
		case <-startDeadline:
			t.Fatal("scheduler did not start")
		case <-time.After(time.Millisecond):
		}
	}
	shutdownErr := shutdownAfterQuiesce(scheduler, func() error {
		checkpoint, err := store.Load()
		if err != nil {
			return err
		}
		if checkpoint.SavedAt.IsZero() || len(checkpoint.Tasks) != 1 || checkpoint.Tasks[0].ID != "handoff" {
			t.Fatalf("poller shutdown started before a complete scheduler checkpoint: %+v", checkpoint)
		}
		err = shutdownService(nil, cancel, done, time.Second)
		stopped = err == nil
		return err
	})
	if shutdownErr != nil {
		t.Fatalf("graceful poller shutdown failed: %v", shutdownErr)
	}
}

func TestValidateConfigurationDoesNotContactSources(t *testing.T) {
	valid := `collectors:
  - id: public-source
    module: http_json
    target: synthetic-source
    endpoint: https://example.invalid/status.json
    metrics:
      - name: synthetic_value
        unit: count
        kind: gauge
        path: value
    interval: 30s
    timeout: 5s
`
	path := filepath.Join(t.TempDir(), "collectors.yaml")
	if err := os.WriteFile(path, []byte(valid), 0600); err != nil {
		t.Fatal(err)
	}
	if err := validateConfiguration([]string{"--config", path}); err != nil {
		t.Fatalf("synthetic configuration failed offline validation: %v", err)
	}
	if err := os.WriteFile(path, []byte("collectors:\n  - unexpected: value\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := validateConfiguration([]string{"--config", path}); err == nil {
		t.Fatal("invalid inventory passed preflight")
	}
}

func TestCompatibilityMetadataListsPersistentFormats(t *testing.T) {
	var got map[string]int
	if err := json.Unmarshal(compatibilityMetadata(), &got); err != nil {
		t.Fatalf("compatibility metadata is invalid JSON: %v", err)
	}
	want := map[string]int{
		"incident_journal": alerts.JournalSchemaVersion,
		"metric_queue":     metricqueue.QueueSchemaVersion,
		"scheduler_state":  engine.SchedulerStateSchemaVersion,
	}
	if len(got) != len(want) {
		t.Fatalf("unexpected compatibility fields: %+v", got)
	}
	for key, value := range want {
		if got[key] != value {
			t.Errorf("compatibility %s = %d, want %d", key, got[key], value)
		}
	}
}

func TestBackgroundWorkerFailureIsReportedBeforeOtherWorkersStop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	schedulerDone := make(chan error, 1)
	queueDone := make(chan error, 1)
	failure, allDone := superviseWorkers(ctx, schedulerDone, queueDone)
	queueErr := errors.New("synthetic queue read failure")
	queueDone <- queueErr
	got := waitForStopOrWorkerFailure(nil, failure)
	if !errors.Is(got, queueErr) {
		t.Fatalf("reported worker failure=%v, want %v", got, queueErr)
	}
	cancel()
	schedulerDone <- nil
	select {
	case got := <-allDone:
		if !errors.Is(got, queueErr) {
			t.Fatalf("combined worker result=%v, want %v", got, queueErr)
		}
	case <-time.After(time.Second):
		t.Fatal("worker supervisor did not finish after shutdown")
	}
}

func TestUnexpectedCleanWorkerExitIsReported(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	workerDone := make(chan error, 1)
	failure, allDone := superviseWorkers(ctx, workerDone)
	workerDone <- nil
	select {
	case err := <-failure:
		if err == nil {
			t.Fatal("unexpected clean worker exit was reported as healthy")
		}
	case <-time.After(time.Second):
		t.Fatal("unexpected clean worker exit was not reported")
	}
	select {
	case <-allDone:
	case <-time.After(time.Second):
		t.Fatal("worker supervisor did not finish")
	}
}

type failingAcceptListener struct{ err error }

func (l failingAcceptListener) Accept() (net.Conn, error) { return nil, l.err }
func (failingAcceptListener) Close() error                { return nil }
func (failingAcceptListener) Addr() net.Addr              { return &net.TCPAddr{} }

func TestPollerControlServerFailureIsSupervised(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveErr := errors.New("synthetic control listener failure")
	controlDone := serveControlServer(&http.Server{}, failingAcceptListener{err: serveErr})
	failure, allDone := superviseWorkers(ctx, controlDone)
	if err := waitForStopOrWorkerFailure(nil, failure); !errors.Is(err, serveErr) {
		t.Fatalf("reported control server failure=%v, want %v", err, serveErr)
	}
	cancel()
	select {
	case <-allDone:
	case <-time.After(time.Second):
		t.Fatal("control server supervisor did not finish after shutdown")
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

func TestLoadInventoryRejectsNonPrivateConfigAndSymlink(t *testing.T) {
	valid := []byte("collectors:\n  - id: self\n    module: self\n    target: monitor\n    interval: 30s\n    timeout: 5s\n")
	t.Run("group-readable", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "inventory.yaml")
		if err := os.WriteFile(path, valid, 0640); err != nil {
			t.Fatal(err)
		}
		if _, err := loadInventory(path); err == nil {
			t.Fatal("accepted group-readable collector configuration")
		}
	})
	t.Run("symlink", func(t *testing.T) {
		root := t.TempDir()
		target := filepath.Join(root, "actual.yaml")
		if err := os.WriteFile(target, valid, 0600); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(root, "inventory.yaml")
		if err := os.Symlink(target, path); err != nil {
			t.Fatal(err)
		}
		if _, err := loadInventory(path); err == nil {
			t.Fatal("accepted symlinked collector configuration")
		}
	})
	t.Run("symlinked-parent", func(t *testing.T) {
		root := t.TempDir()
		actual := filepath.Join(root, "actual")
		if err := os.Mkdir(actual, 0700); err != nil {
			t.Fatal(err)
		}
		private := filepath.Join(actual, "private")
		if err := os.Mkdir(private, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(private, "inventory.yaml"), valid, 0600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(root, "linked")
		if err := os.Symlink(actual, link); err != nil {
			t.Fatal(err)
		}
		if _, err := loadInventory(filepath.Join(link, "private", "inventory.yaml")); err == nil {
			t.Fatal("accepted collector configuration beneath a symlinked parent")
		}
	})
}

func TestOpenInventoryFileRejectsSymlink(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "actual.yaml")
	if err := os.WriteFile(target, []byte("synthetic inventory"), 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "inventory.yaml")
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	file, err := openInventoryFile(path)
	if err == nil {
		_ = file.Close()
		t.Fatal("opened a symlinked inventory file")
	}
}

func TestInventoryFileCheckRejectsPermissionsChangedAfterPathCheck(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.yaml")
	if err := os.WriteFile(path, []byte("synthetic config"), 0600); err != nil {
		t.Fatal(err)
	}
	pathInfo, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0640); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	openedInfo, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if samePrivateInventoryFile(pathInfo, openedInfo) {
		t.Fatal("accepted permissions changed after path validation")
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

func TestLoadInventorySnapshotReturnsWatcherBaseline(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.yaml")
	data := []byte("collectors:\n  - id: self\n    module: self\n    target: monitor\n    interval: 30s\n    timeout: 5s\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	inventory, loadedVersion, err := loadInventorySnapshot(path)
	if err != nil {
		t.Fatal(err)
	}
	currentVersion, err := configFileVersion(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Collectors) == 0 || loadedVersion != currentVersion {
		t.Fatalf("loaded inventory and watcher baseline disagree: collectors=%d loaded=%x current=%x", len(inventory.Collectors), loadedVersion, currentVersion)
	}
}

func TestLoadInventorySnapshotUsesSelfCollectorWhenManagedFileIsNotCreatedYet(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collectors.yaml")
	inventory, version, err := loadInventorySnapshot(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Collectors) != 1 || inventory.Collectors[0].Module != "self" || version == ([32]byte{}) {
		t.Fatalf("unexpected bootstrap inventory: %+v version=%x", inventory, version)
	}
}

func TestConfigWatcherDetectsChangeAfterInventoryWasLoaded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.yaml")
	if err := os.WriteFile(path, []byte("loaded configuration"), 0600); err != nil {
		t.Fatal(err)
	}
	loadedVersion, err := configFileVersion(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("configuration changed before watcher start"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reloaded := make(chan struct{})
	go watchConfigFromVersion(ctx, path, 10*time.Millisecond, loadedVersion, func() error {
		close(reloaded)
		return nil
	})
	select {
	case <-reloaded:
	case <-time.After(time.Second):
		t.Fatal("watcher ignored a change made after the initial inventory load")
	}
}

func TestBuildTasksFingerprintsEffectiveCollectorConfiguration(t *testing.T) {
	base := config.Inventory{Collectors: []config.Collector{{ID: "self", Module: "self", Target: "monitor", Interval: config.Duration(30 * time.Second), Timeout: config.Duration(5 * time.Second)}}}
	first, err := buildTasks(base)
	if err != nil {
		t.Fatal(err)
	}
	changed := base
	changed.Collectors = append([]config.Collector(nil), base.Collectors...)
	changed.Collectors[0].Interval = config.Duration(45 * time.Second)
	second, err := buildTasks(changed)
	if err != nil {
		t.Fatal(err)
	}
	if first[0].ConfigFingerprint == "" || first[0].ConfigFingerprint == second[0].ConfigFingerprint {
		t.Fatal("collector configuration change did not change its fingerprint")
	}
}

func TestBuildTasksFingerprintChangesWhenCredentialEnvironmentChanges(t *testing.T) {
	definition := config.Collector{
		ID: "synthetic-http", Module: "http_json", Target: "synthetic-source",
		Endpoint: "https://example.invalid/metrics.json", TokenEnv: "HOMEMONITOR_TEST_TOKEN",
		Metrics:  []config.Metric{{Name: "synthetic_value", Unit: "count", Kind: "gauge", Path: "data.value"}},
		Interval: config.Duration(30 * time.Second), Timeout: config.Duration(5 * time.Second),
	}
	inventory := config.Inventory{Collectors: []config.Collector{definition}}
	t.Setenv("HOMEMONITOR_TEST_TOKEN", "synthetic-first-value")
	first, err := buildTasks(inventory)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOMEMONITOR_TEST_TOKEN", "synthetic-second-value")
	second, err := buildTasks(inventory)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 1 || len(second) != 1 || first[0].ConfigFingerprint == second[0].ConfigFingerprint {
		t.Fatal("credential rotation did not change the collector configuration fingerprint")
	}
	if strings.Contains(first[0].ConfigFingerprint, "synthetic-first-value") || strings.Contains(second[0].ConfigFingerprint, "synthetic-second-value") {
		t.Fatal("collector fingerprint contains a credential value instead of only its digest")
	}
}

func TestInitialAndReloadTasksKeepUnchangedFingerprint(t *testing.T) {
	inventory := config.Inventory{Collectors: []config.Collector{{
		ID: "self", Module: "self", Target: "monitor",
		Interval: config.Duration(30 * time.Second), Timeout: config.Duration(5 * time.Second),
	}}}
	initial, err := buildInitialTasks(inventory)
	if err != nil {
		t.Fatal(err)
	}
	reloaded, err := buildTasks(inventory)
	if err != nil {
		t.Fatal(err)
	}
	if len(initial) != 1 || len(reloaded) != 1 || initial[0].ConfigFingerprint == "" || initial[0].ConfigFingerprint != reloaded[0].ConfigFingerprint {
		t.Fatalf("unchanged startup task would be replaced on reload: initial=%+v reloaded=%+v", initial, reloaded)
	}
}

func TestWatchConfigRetriesWhenFailedFileChangesAndStopsOnContext(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.yaml")
	if err := os.WriteFile(path, []byte("first"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	done := make(chan struct{})
	failed := make(chan struct{})
	ready := make(chan struct{})
	go func() {
		watchConfigWithReady(ctx, path, 10*time.Millisecond, func() error {
			if calls.Add(1) == 1 {
				close(failed)
				return errors.New("synthetic temporary reload failure")
			}
			close(done)
			return nil
		}, ready)
	}()
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("watcher did not start")
	}
	if err := os.WriteFile(path, []byte("second version"), 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-failed:
	case <-time.After(time.Second):
		t.Fatal("watcher did not attempt the changed configuration")
	}
	if err := os.WriteFile(path, []byte("third version after repair"), 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("watcher did not retry the changed configuration")
	}
	cancel()
}

func TestWatchConfigRetriesTransientFailureWithoutAnotherFileChange(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.yaml")
	if err := os.WriteFile(path, []byte("initial"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	failed := make(chan struct{})
	completed := make(chan struct{})
	ready := make(chan struct{})
	go watchConfigWithReady(ctx, path, 10*time.Millisecond, func() error {
		if calls.Add(1) == 1 {
			close(failed)
			return errors.New("synthetic temporary reload failure")
		}
		close(completed)
		return nil
	}, ready)
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("watcher did not start")
	}
	if err := os.WriteFile(path, []byte("new valid config"), 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-failed:
	case <-time.After(time.Second):
		t.Fatal("watcher did not attempt the changed configuration")
	}
	select {
	case <-completed:
	case <-time.After(time.Second):
		t.Fatal("watcher did not retry the same configuration after a transient failure")
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("reload attempts=%d, want exactly 2 before success", got)
	}
}

type synchronizedStringWriter struct {
	mu    sync.Mutex
	value strings.Builder
}

type discardingMetricSink struct{}

func (discardingMetricSink) Write(context.Context, []series.Sample) error { return nil }

func (w *synchronizedStringWriter) Write(data []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.value.Write(data)
}

func (w *synchronizedStringWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.value.String()
}

func TestConfigWatcherLogsStatFailureOnceUntilRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.yaml")
	contents := []byte("initial configuration")
	if err := os.WriteFile(path, contents, 0600); err != nil {
		t.Fatal(err)
	}
	initialVersion, err := configFileVersion(path)
	if err != nil {
		t.Fatal(err)
	}
	logs := &synchronizedStringWriter{}
	previousOutput := log.Writer()
	log.SetOutput(logs)
	t.Cleanup(func() { log.SetOutput(previousOutput) })

	ctx, cancel := context.WithCancel(context.Background())
	reloaded := make(chan struct{}, 1)
	done := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("configuration watcher did not stop")
		}
	})
	go func() {
		defer close(done)
		watchConfigFromVersion(ctx, path, 10*time.Millisecond, initialVersion, func() error {
			select {
			case reloaded <- struct{}{}:
			default:
			}
			return nil
		})
	}()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	time.Sleep(45 * time.Millisecond)
	const statError = "configuration watcher cannot stat inventory"
	if got := strings.Count(logs.String(), statError); got != 1 {
		t.Fatalf("repeated watcher stat failures logged %d times, want one", got)
	}
	if err := os.WriteFile(path, contents, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reloaded:
	case <-time.After(time.Second):
		t.Fatal("watcher did not reload after inventory returned")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	time.Sleep(35 * time.Millisecond)
	if got := strings.Count(logs.String(), statError); got != 2 {
		t.Fatalf("watcher did not log the new failure after recovery: got %d entries, want two", got)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("configuration watcher did not stop")
	}
}

func TestConfigWatcherWaitsForSymlinkedParentToBeReplacedWithRealDirectory(t *testing.T) {
	root := t.TempDir()
	parent := filepath.Join(root, "config")
	if err := os.Mkdir(parent, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(parent, "inventory.yaml")
	if err := os.WriteFile(path, []byte("initial"), 0600); err != nil {
		t.Fatal(err)
	}
	initialVersion, err := configFileVersion(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	done := make(chan struct{})
	reloaded := make(chan struct{}, 1)
	go func() {
		defer close(done)
		watchConfigFromVersion(ctx, path, 10*time.Millisecond, initialVersion, func() error {
			calls.Add(1)
			reloaded <- struct{}{}
			return nil
		})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("configuration watcher did not stop")
		}
	})
	moved := filepath.Join(root, "moved-config")
	if err := os.Rename(parent, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(moved, parent); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(moved, "inventory.yaml"), []byte("replacement"), 0600); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if got := calls.Load(); got != 0 {
		t.Fatalf("watcher reloaded through a symlinked parent: calls=%d", got)
	}
	if err := os.Remove(parent); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(moved, parent); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reloaded:
	case <-time.After(time.Second):
		t.Fatal("watcher did not reload after the real config directory was restored")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("reload attempts=%d, want 1", got)
	}
}

func TestConfigWatcherReloadsRunningSchedulerAfterAtomicInventoryReplace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.yaml")
	writeInventory := func(path string, interval string) {
		t.Helper()
		contents := "collectors:\n  - id: self\n    module: self\n    target: monitor\n    interval: " + interval + "\n    timeout: 5s\n"
		if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeInventory(path, "30s")
	inventory, configVersion, err := loadInventorySnapshot(path)
	if err != nil {
		t.Fatal(err)
	}
	tasks, err := buildInitialTasks(inventory)
	if err != nil {
		t.Fatal(err)
	}
	scheduler := &engine.Scheduler{Tasks: tasks, Sink: discardingMetricSink{}, Workers: 1}
	schedulerCtx, cancelScheduler := context.WithCancel(context.Background())
	schedulerDone := make(chan error, 1)
	go func() { schedulerDone <- scheduler.Run(schedulerCtx) }()
	t.Cleanup(func() {
		cancelScheduler()
		select {
		case err := <-schedulerDone:
			if err != nil {
				t.Errorf("scheduler stopped with error: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("scheduler did not stop")
		}
	})
	deadline := time.After(time.Second)
	for {
		if err := scheduler.Reload(context.Background(), tasks); err == nil {
			break
		}
		select {
		case <-deadline:
			t.Fatal("scheduler did not start")
		case <-time.After(time.Millisecond):
		}
	}
	if got := scheduler.MaxTaskInterval(); got != 30*time.Second {
		t.Fatalf("initial scheduler interval=%s, want 30s", got)
	}
	watcherCtx, cancelWatcher := context.WithCancel(context.Background())
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		watchConfigFromVersion(watcherCtx, path, 10*time.Millisecond, configVersion, func() error {
			return reloadPollerConfig(watcherCtx, path, scheduler, nil)
		})
	}()
	t.Cleanup(func() {
		cancelWatcher()
		select {
		case <-watcherDone:
		case <-time.After(time.Second):
			t.Error("configuration watcher did not stop")
		}
	})
	temporary := path + ".next"
	writeInventory(temporary, "45s")
	if err := os.Rename(temporary, path); err != nil {
		t.Fatal(err)
	}
	reloadDeadline := time.After(time.Second)
	for scheduler.MaxTaskInterval() != 45*time.Second {
		select {
		case <-reloadDeadline:
			t.Fatal("running scheduler did not adopt atomically replaced inventory")
		case <-time.After(time.Millisecond):
		}
	}
	if err := os.WriteFile(temporary, []byte("collectors: ["), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(temporary, path); err != nil {
		t.Fatal(err)
	}
	if err := reloadPollerConfig(watcherCtx, path, scheduler, nil); err == nil {
		t.Fatal("invalid candidate inventory was accepted")
	}
	if got := scheduler.MaxTaskInterval(); got != 45*time.Second {
		t.Fatalf("invalid candidate replaced the accepted scheduler config: interval=%s", got)
	}
	writeInventory(temporary, "60s")
	if err := os.Rename(temporary, path); err != nil {
		t.Fatal(err)
	}
	repairDeadline := time.After(time.Second)
	for scheduler.MaxTaskInterval() != 60*time.Second {
		select {
		case <-repairDeadline:
			t.Fatal("watcher did not recover after the invalid inventory was repaired")
		case <-time.After(time.Millisecond):
		}
	}
	cancelWatcher()
	<-watcherDone
}

func TestReloadPollerConfigKeepsCollectorsWhenActiveAlertRuleRemovalFails(t *testing.T) {
	dataDir := t.TempDir()
	t.Setenv("HOMEMONITOR_DATA_DIR", dataDir)
	path := filepath.Join(dataDir, "inventory.yaml")
	writeInventory := func(path, interval string, includeRule bool) {
		t.Helper()
		contents := "collectors:\n  - id: self\n    module: self\n    target: monitor\n    interval: " + interval + "\n    timeout: 5s\n"
		if includeRule {
			contents += "alert_rules:\n  - id: hot\n    metric: temperature_celsius\n    unit: C\n    direction: above\n    threshold: 70\n    severity: warning\n    consecutive: 1\n    recovery_consecutive: 1\n"
		} else {
			contents += "alert_rules: []\n"
		}
		if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeInventory(path, "30s", true)
	inventory, err := loadInventory(path)
	if err != nil {
		t.Fatal(err)
	}
	tasks, err := buildInitialTasks(inventory)
	if err != nil {
		t.Fatal(err)
	}
	processor, err := alerts.New(inventory.AlertRules, nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	observation := &series.Sample{Metric: "temperature_celsius", Unit: "C", Kind: series.Gauge, Labels: map[string]string{"device": "monitor"}, Time: now, Value: 80}
	if _, err := processor.Evaluate("monitor", observation, nil, now, time.Minute); err != nil {
		t.Fatal(err)
	}
	if len(processor.Active()) != 1 {
		t.Fatal("expected active incident before configuration reload")
	}
	scheduler := &engine.Scheduler{Tasks: tasks, Sink: discardingMetricSink{}, Workers: 1}
	runCtx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- scheduler.Run(runCtx) }()
	defer func() {
		stop()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("scheduler stopped with error: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("scheduler did not stop")
		}
	}()
	startDeadline := time.After(time.Second)
	for {
		if err := scheduler.Reload(context.Background(), tasks); err == nil {
			break
		}
		select {
		case <-startDeadline:
			t.Fatal("scheduler did not start")
		case <-time.After(time.Millisecond):
		}
	}

	writeInventory(path, "45s", false)
	if err := reloadPollerConfig(runCtx, path, scheduler, processor); err == nil {
		t.Fatal("removed an alert rule with an active incident")
	}
	if got := scheduler.MaxTaskInterval(); got != 30*time.Second {
		t.Fatalf("collector config changed despite alert-rule commit failure: %s", got)
	}
	if len(processor.Active()) != 1 {
		t.Fatal("failed configuration reload changed active incident state")
	}

	recoveryAt := now.Add(time.Second)
	observation = &series.Sample{Metric: "temperature_celsius", Unit: "C", Kind: series.Gauge, Labels: map[string]string{"device": "monitor"}, Time: recoveryAt, Value: 60}
	evaluation, err := processor.Evaluate("monitor", observation, nil, recoveryAt, time.Minute)
	if err != nil || evaluation.Incident != nil || len(processor.Active()) != 0 {
		t.Fatalf("failed reload did not preserve the old rule for incident recovery: evaluation=%+v active=%+v err=%v", evaluation, processor.Active(), err)
	}
	writeInventory(path, "45s", false)
	if err := reloadPollerConfig(runCtx, path, scheduler, processor); err != nil {
		t.Fatalf("valid joint reload failed after incident recovery: %v", err)
	}
	if got := scheduler.MaxTaskInterval(); got != 45*time.Second {
		t.Fatalf("valid collector config was not committed: interval=%s", got)
	}
	probeAt := now.Add(2 * time.Second)
	observation = &series.Sample{Metric: "temperature_celsius", Unit: "C", Kind: series.Gauge, Labels: map[string]string{"device": "monitor"}, Time: probeAt, Value: 80}
	evaluation, err = processor.Evaluate("monitor", observation, nil, probeAt, time.Minute)
	if err != nil || evaluation.Incident != nil {
		t.Fatalf("removed alert rule remained active after successful reload: %+v err=%v", evaluation, err)
	}
}

func TestConfigFileVersionDetectsContentChangeWithSameSizeAndMtime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.yaml")
	if err := os.WriteFile(path, []byte("aaaa"), 0600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	before, err := configFileVersion(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("bbbb"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	after, err := configFileVersion(path)
	if err != nil {
		t.Fatal(err)
	}
	if before == after {
		t.Fatal("content-only config change was not detected")
	}
}

func TestPollerOwnershipLockIsExclusiveAndReleased(t *testing.T) {
	dataDir := t.TempDir()
	if err := os.Chmod(dataDir, 0700); err != nil {
		t.Fatal(err)
	}
	first, err := acquirePollerOwnership(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := acquirePollerOwnership(dataDir); err == nil {
		t.Fatal("second poller acquired the same persistent data directory")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := acquirePollerOwnership(dataDir)
	if err != nil {
		t.Fatalf("ownership lock remained held after close: %v", err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPollerOwnershipLockExcludesAnotherProcess(t *testing.T) {
	dataDir := t.TempDir()
	if err := os.Chmod(dataDir, 0700); err != nil {
		t.Fatal(err)
	}
	owner, err := acquirePollerOwnership(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()

	cmd := exec.Command(os.Args[0], "-test.run=^TestPollerOwnershipLockSubprocess$")
	cmd.Env = append(os.Environ(), "HOMEMONITOR_POLLER_LOCK_TEST_DIR="+dataDir)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("subprocess did not observe the existing poller lock: %v\n%s", err, output)
	}
}

func TestPollerOwnershipLockSubprocess(t *testing.T) {
	dataDir := os.Getenv("HOMEMONITOR_POLLER_LOCK_TEST_DIR")
	if dataDir == "" {
		t.Skip("subprocess helper")
	}
	file, err := acquirePollerOwnership(dataDir)
	if err == nil {
		_ = file.Close()
		t.Fatal("second process acquired the existing poller lock")
	}
}

func TestPollerOwnershipRejectsUnsafePathAndLockFile(t *testing.T) {
	unsafeDir := t.TempDir()
	if err := os.Chmod(unsafeDir, 0750); err != nil {
		t.Fatal(err)
	}
	if _, err := acquirePollerOwnership(unsafeDir); err == nil {
		t.Fatal("poller accepted a group-accessible data directory")
	}

	dataDir := t.TempDir()
	if err := os.Chmod(dataDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("outside", filepath.Join(dataDir, ".poller.lock")); err != nil {
		t.Fatal(err)
	}
	if _, err := acquirePollerOwnership(dataDir); err == nil {
		t.Fatal("poller followed a symlink ownership lock")
	}
}

func TestConfigFileVersionDetectsPermissionChangeWithSameContentAndMtime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.yaml")
	if err := os.WriteFile(path, []byte("synthetic config"), 0600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	before, err := configFileVersion(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	after, err := configFileVersion(path)
	if err != nil {
		t.Fatal(err)
	}
	if before == after {
		t.Fatal("permission-only config change was not detected")
	}
}

func TestSameFileSnapshotDetectsChangedSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inventory.yaml")
	if err := os.WriteFile(path, []byte("first inventory"), 0600); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("second inventory with a changed size"), 0600); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if sameFileSnapshot(before, after) {
		t.Fatal("accepted inventory metadata that changed while being read")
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

func TestSeparatedAPIStartsWithoutPollerState(t *testing.T) {
	if os.Getenv("HOMEMONITOR_TEST_API_HELPER") == "1" {
		os.Setenv("HOMEMONITOR_PROCESS_MODE", "api")
		runSeparated("api")
		return
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestSeparatedAPIStartsWithoutPollerState$")
	cmd.Env = []string{
		"HOMEMONITOR_TEST_API_HELPER=1",
		"HOMEMONITOR_LISTEN_ADDR=" + addr,
		"HOMEMONITOR_VICTORIA_URL=http://127.0.0.1:8428",
		"HOMEMONITOR_CONTROL_SOCKET=" + filepath.Join(t.TempDir(), "missing-control.sock"),
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	endpoint := "http://" + addr + "/healthz"
	deadline := time.Now().Add(2 * time.Second)
	var response *http.Response
	for time.Now().Before(deadline) {
		response, err = http.Get(endpoint)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("API-only process did not start without poller state: %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("health status=%d, want %d", response.StatusCode, http.StatusOK)
	}
	response, err = http.Get("http://" + addr + "/api/v1/status")
	if err != nil {
		t.Fatalf("API-only process did not answer status while poller was absent: %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status endpoint code=%d, want %d while poller is absent", response.StatusCode, http.StatusServiceUnavailable)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("API-only process did not stop cleanly: %v", err)
	}
}

func TestSeparatedAPIShutdownLeavesPollerAvailable(t *testing.T) {
	if os.Getenv("HOMEMONITOR_TEST_API_POLLERS_HELPER") == "api" {
		os.Setenv("HOMEMONITOR_PROCESS_MODE", "api")
		runSeparated("api")
		return
	}
	if os.Getenv("HOMEMONITOR_TEST_API_POLLERS_HELPER") == "poller" {
		runSeparated("poller")
		return
	}
	dataDir := t.TempDir()
	if err := os.Chmod(dataDir, 0700); err != nil {
		t.Fatal(err)
	}
	socketDir := filepath.Join(dataDir, "control")
	if err := os.Mkdir(socketDir, 0750); err != nil {
		t.Fatal(err)
	}
	controlSocket := filepath.Join(socketDir, "control.sock")
	vm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer vm.Close()
	poller := exec.Command(os.Args[0], "-test.run=^TestSeparatedAPIShutdownLeavesPollerAvailable$")
	poller.Env = []string{
		"HOMEMONITOR_TEST_API_POLLERS_HELPER=poller",
		"HOMEMONITOR_DATA_DIR=" + dataDir,
		"HOMEMONITOR_CONTROL_SOCKET=" + controlSocket,
		"HOMEMONITOR_VICTORIA_URL=" + vm.URL,
	}
	if err := poller.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if poller.ProcessState == nil {
			_ = poller.Process.Kill()
			_ = poller.Wait()
		}
	})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if info, err := os.Lstat(controlSocket); err == nil && info.Mode()&os.ModeSocket != 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if info, err := os.Lstat(controlSocket); err != nil || info.Mode()&os.ModeSocket == 0 {
		t.Fatalf("poller control socket was not created: info=%v err=%v", info, err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	apiProcess := exec.Command(os.Args[0], "-test.run=^TestSeparatedAPIShutdownLeavesPollerAvailable$")
	apiProcess.Env = []string{
		"HOMEMONITOR_TEST_API_POLLERS_HELPER=api",
		"HOMEMONITOR_LISTEN_ADDR=" + addr,
		"HOMEMONITOR_VICTORIA_URL=" + vm.URL,
		"HOMEMONITOR_CONTROL_SOCKET=" + controlSocket,
	}
	if err := apiProcess.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if apiProcess.ProcessState == nil {
			_ = apiProcess.Process.Kill()
			_ = apiProcess.Wait()
		}
	})
	client := &http.Client{Timeout: 250 * time.Millisecond}
	statusURL := "http://" + addr + "/api/v1/status"
	deadline = time.Now().Add(2 * time.Second)
	var response *http.Response
	for time.Now().Before(deadline) {
		response, err = client.Get(statusURL)
		if err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("API did not read status from the running poller: %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("API poller status code=%d want %d", response.StatusCode, http.StatusOK)
	}
	if err := poller.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := poller.Wait(); err != nil {
		t.Fatalf("poller did not stop cleanly while API remained active: %v", err)
	}
	response, err = client.Get("http://" + addr + "/healthz")
	if err != nil {
		t.Fatalf("API stopped with poller: %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("API health after poller shutdown=%d want %d", response.StatusCode, http.StatusOK)
	}
	response, err = client.Get(statusURL)
	if err != nil {
		t.Fatalf("API did not answer after poller shutdown: %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("API status without poller=%d want %d", response.StatusCode, http.StatusServiceUnavailable)
	}
	restartedPoller := exec.Command(os.Args[0], "-test.run=^TestSeparatedAPIShutdownLeavesPollerAvailable$")
	restartedPoller.Env = []string{
		"HOMEMONITOR_TEST_API_POLLERS_HELPER=poller",
		"HOMEMONITOR_DATA_DIR=" + dataDir,
		"HOMEMONITOR_CONTROL_SOCKET=" + controlSocket,
		"HOMEMONITOR_VICTORIA_URL=" + vm.URL,
	}
	if err := restartedPoller.Start(); err != nil {
		t.Fatal(err)
	}
	poller = restartedPoller
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if info, err := os.Lstat(controlSocket); err == nil && info.Mode()&os.ModeSocket != 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if info, err := os.Lstat(controlSocket); err != nil || info.Mode()&os.ModeSocket == 0 {
		t.Fatalf("restarted poller control socket was not created: info=%v err=%v", info, err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		response, err = client.Get(statusURL)
		if err == nil && response.StatusCode == http.StatusOK {
			_ = response.Body.Close()
			break
		}
		if response != nil {
			_ = response.Body.Close()
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil || response == nil || response.StatusCode != http.StatusOK {
		t.Fatalf("API did not recover poller status after poller restart: response=%v err=%v", response, err)
	}
	if err := apiProcess.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := apiProcess.Wait(); err != nil {
		t.Fatalf("API process did not stop cleanly: %v", err)
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 250 * time.Millisecond}).DialContext(ctx, "unix", controlSocket)
	}}
	controlClient := &http.Client{Transport: transport, Timeout: time.Second}
	defer transport.CloseIdleConnections()
	response, err = controlClient.Get("http://homemonitor/v1/healthz")
	if err != nil {
		t.Fatalf("poller stopped with API process: %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("poller health after API shutdown=%d want %d", response.StatusCode, http.StatusOK)
	}
	if err := poller.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := poller.Wait(); err != nil {
		t.Fatalf("poller did not stop cleanly: %v", err)
	}
	if _, err := os.Lstat(controlSocket); !os.IsNotExist(err) {
		t.Fatalf("poller control socket remained after shutdown: err=%v", err)
	}
}

func TestPollerSIGTERMCheckpointsAndKeepsUndeliveredMetricBatch(t *testing.T) {
	if os.Getenv("HOMEMONITOR_TEST_POLLER_HELPER") == "1" {
		runSeparated("poller")
		return
	}
	dataDir := t.TempDir()
	if err := os.Chmod(dataDir, 0700); err != nil {
		t.Fatal(err)
	}
	queueDir := filepath.Join(dataDir, "metric-queue")
	queue, err := metricqueue.Open(queueDir, 64<<20, idleSink{})
	if err != nil {
		t.Fatal(err)
	}
	sample := series.Sample{
		Metric: "synthetic_sigterm_queued", Unit: "count", Kind: series.Gauge,
		Labels: map[string]string{"device": "synthetic-host"}, Time: time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC), Value: 7,
	}
	if err := queue.Write(context.Background(), []series.Sample{sample}); err != nil {
		t.Fatal(err)
	}
	if err := queue.Close(); err != nil {
		t.Fatal(err)
	}
	inventory, _, err := loadInventorySnapshot("")
	if err != nil {
		t.Fatal(err)
	}
	tasks, err := buildInitialTasks(inventory)
	if err != nil || len(tasks) == 0 {
		t.Fatalf("load default scheduler tasks: tasks=%d err=%v", len(tasks), err)
	}
	checkpointStore, err := engine.NewFileStateStore(filepath.Join(dataDir, "scheduler-state.json"))
	if err != nil {
		t.Fatal(err)
	}
	savedAt := time.Now().Add(-time.Minute).UTC()
	savedCheckpoint := engine.Checkpoint{Version: engine.SchedulerStateSchemaVersion, SavedAt: savedAt}
	for _, task := range tasks {
		savedCheckpoint.Tasks = append(savedCheckpoint.Tasks, engine.TaskCheckpoint{ID: task.ID,
			ConfigFingerprint: task.ConfigFingerprint, NextRun: savedAt.Add(time.Minute), Backoff: time.Second})
	}
	if err := checkpointStore.Save(savedCheckpoint); err != nil {
		t.Fatal(err)
	}
	checkpointBefore, err := os.ReadFile(filepath.Join(dataDir, "scheduler-state.json"))
	if err != nil {
		t.Fatal(err)
	}
	queuedFiles, err := filepath.Glob(filepath.Join(queueDir, "*.batch"))
	if err != nil || len(queuedFiles) != 1 {
		t.Fatalf("prepared queue files=%v err=%v", queuedFiles, err)
	}
	queuedBefore, err := os.ReadFile(queuedFiles[0])
	if err != nil {
		t.Fatal(err)
	}
	requestStarted := make(chan []byte, 1)
	stopHandler := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, readErr := io.ReadAll(r.Body)
		if readErr != nil {
			return
		}
		select {
		case requestStarted <- body:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-stopHandler:
		}
	}))
	defer func() {
		close(stopHandler)
		server.Close()
	}()
	socketDir := filepath.Join(dataDir, "control")
	if err := os.Mkdir(socketDir, 0750); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(socketDir, "control.sock")
	cmd := exec.Command(os.Args[0], "-test.run=^TestPollerSIGTERMCheckpointsAndKeepsUndeliveredMetricBatch$")
	cmd.Env = []string{
		"HOMEMONITOR_TEST_POLLER_HELPER=1",
		"HOMEMONITOR_DATA_DIR=" + dataDir,
		"HOMEMONITOR_CONTROL_SOCKET=" + socket,
		"HOMEMONITOR_VICTORIA_URL=" + server.URL,
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		info, err := os.Lstat(socket)
		if err == nil && info.Mode()&os.ModeSocket != 0 {
			break
		}
		if err != nil && !os.IsNotExist(err) {
			t.Fatalf("stat poller control socket: %v", err)
		}
		if cmd.ProcessState != nil {
			t.Fatal("poller exited before creating its control socket")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Lstat(socket); err != nil {
		t.Fatalf("poller control socket was not created: %v", err)
	}
	select {
	case body := <-requestStarted:
		if !strings.Contains(string(body), "synthetic_sigterm_queued") || !strings.Contains(string(body), strconv.FormatInt(sample.Time.UnixMilli(), 10)) {
			t.Fatalf("poller did not send the original queued metric and timestamp: %q", body)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("poller did not begin delivering the persisted batch")
	}
	statusTransport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 250 * time.Millisecond}).DialContext(ctx, "unix", socket)
	}}
	statusClient := &http.Client{Transport: statusTransport, Timeout: time.Second}
	defer statusTransport.CloseIdleConnections()
	statusDeadline := time.Now().Add(400 * time.Millisecond)
	for time.Now().Before(statusDeadline) {
		response, statusErr := statusClient.Get("http://homemonitor/v1/status")
		if statusErr != nil {
			t.Fatalf("read poller startup status while replay is blocked: %v", statusErr)
		}
		var runtimeStatus struct {
			Collectors  map[string]json.RawMessage `json:"collectors"`
			MetricQueue struct {
				PendingBatches int `json:"pending_batches"`
			} `json:"metric_queue"`
		}
		decodeErr := json.NewDecoder(response.Body).Decode(&runtimeStatus)
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK || decodeErr != nil {
			t.Fatalf("invalid poller startup status: code=%d decode=%v", response.StatusCode, decodeErr)
		}
		if len(runtimeStatus.Collectors) != 0 || runtimeStatus.MetricQueue.PendingBatches != 1 {
			t.Fatalf("poller scheduled new collections before replay drained: collectors=%d queue=%+v",
				len(runtimeStatus.Collectors), runtimeStatus.MetricQueue)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	select {
	case err := <-waited:
		if err != nil {
			t.Fatalf("poller did not exit cleanly after SIGTERM: %v", err)
		}
	case <-time.After(3 * time.Second):
		_ = cmd.Process.Kill()
		<-waited
		t.Fatal("poller did not stop after SIGTERM")
	}
	data, err := os.ReadFile(filepath.Join(dataDir, "scheduler-state.json"))
	if err != nil {
		t.Fatalf("poller removed the saved scheduler checkpoint while replay was blocked: %v", err)
	}
	var checkpoint engine.Checkpoint
	if err := json.Unmarshal(data, &checkpoint); err != nil {
		t.Fatalf("decode scheduler checkpoint: %v", err)
	}
	if checkpoint.Version != engine.SchedulerStateSchemaVersion || checkpoint.SavedAt.IsZero() || len(checkpoint.Tasks) == 0 {
		t.Fatalf("saved checkpoint was not preserved during blocked replay: %+v", checkpoint)
	}
	if !bytes.Equal(data, checkpointBefore) {
		t.Fatal("scheduler checkpoint changed even though queue replay blocked scheduler startup")
	}
	queuedAfter, err := os.ReadFile(queuedFiles[0])
	if err != nil || !bytes.Equal(queuedAfter, queuedBefore) {
		t.Fatalf("SIGTERM changed or removed the undelivered metric batch: err=%v", err)
	}
	delivered := make(chan []series.Sample, 1)
	reopened, err := metricqueue.Open(queueDir, 64<<20, captureSink{batches: delivered})
	if err != nil {
		t.Fatalf("queue could not replay persisted batch after poller exit: %v", err)
	}
	replayCtx, cancelReplay := context.WithCancel(context.Background())
	replayDone := make(chan error, 1)
	go func() { replayDone <- reopened.Run(replayCtx) }()
	select {
	case batch := <-delivered:
		if len(batch) != 1 || batch[0].Metric != sample.Metric || !batch[0].Time.Equal(sample.Time) || batch[0].Labels["device"] != sample.Labels["device"] || batch[0].Value != sample.Value {
			cancelReplay()
			t.Fatalf("replayed metric changed identity or timestamp: %+v", batch)
		}
	case <-time.After(time.Second):
		cancelReplay()
		t.Fatal("reopened queue did not replay the persisted metric batch")
	}
	cancelReplay()
	select {
	case err := <-replayDone:
		if err != nil {
			t.Fatalf("reopened queue delivery failed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("reopened queue did not stop after replay")
	}
	if status := reopened.Status(); status.PendingBatches != 0 || status.PendingBytes != 0 {
		t.Fatalf("successfully replayed batch remains pending: %+v", status)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}
}
