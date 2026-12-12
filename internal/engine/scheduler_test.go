package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Boym323/HomeMonitor/internal/alerts"
	"github.com/Boym323/HomeMonitor/internal/series"
)

type fakeClock struct {
	mu      sync.Mutex
	now     time.Time
	tickers []*fakeTicker
}
type fakeTicker struct{ ch chan time.Time }

func (c *fakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *fakeClock) NewTicker(time.Duration) Ticker {
	t := &fakeTicker{ch: make(chan time.Time, 1)}
	c.mu.Lock()
	c.tickers = append(c.tickers, t)
	c.mu.Unlock()
	return t
}
func (t *fakeTicker) C() <-chan time.Time { return t.ch }
func (t *fakeTicker) Stop()               {}
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	tickers := append([]*fakeTicker(nil), c.tickers...)
	c.mu.Unlock()
	for _, t := range tickers {
		select {
		case t.ch <- now:
		default:
		}
	}
}

type testCollector struct {
	calls atomic.Int32
	fail  bool
	wait  bool
}

func (c *testCollector) Collect(ctx context.Context, _ string) ([]series.Sample, error) {
	c.calls.Add(1)
	if c.wait {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if c.fail {
		return nil, errors.New("synthetic failure")
	}
	return []series.Sample{{Metric: "synthetic_value", Unit: "count", Kind: series.Gauge, Labels: map[string]string{"source": "test"}, Time: time.Now(), Value: 1}}, nil
}

type testSink struct{ calls atomic.Int32 }

func (s *testSink) Write(context.Context, []series.Sample) error { s.calls.Add(1); return nil }

type failingStateStore struct{}

func (failingStateStore) Load() (Checkpoint, error) {
	return Checkpoint{Version: SchedulerStateSchemaVersion}, nil
}
func (failingStateStore) Save(Checkpoint) error { return errors.New("synthetic checkpoint failure") }

type errorSink struct{}

func (errorSink) Write(context.Context, []series.Sample) error {
	return errors.New("synthetic storage error")
}

func TestSchedulerWritesAndStopsCleanly(t *testing.T) {
	c := &testCollector{}
	sink := &testSink{}
	scheduler := &Scheduler{Tasks: []Task{{ID: "test", Target: "synthetic", Interval: time.Second, Timeout: 200 * time.Millisecond, Collector: c}}, Sink: sink, Workers: 1}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- scheduler.Run(ctx) }()
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			select {
			case <-ctx.Done():
				return
			default:
				scheduler.Status()
				time.Sleep(time.Millisecond)
			}
		}
	}()
	deadline := time.After(2 * time.Second)
	for sink.calls.Load() == 0 {
		select {
		case <-deadline:
			t.Fatal("collector result not written")
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	<-readerDone
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("scheduler did not stop")
	}
	if got := scheduler.Status()["test"]; got.LastSuccess.IsZero() || got.Failures != 0 {
		t.Fatalf("unexpected status: %+v", got)
	}
}

func TestSchedulerCancellationDoesNotRunQueuedJobsOrBlockWorkers(t *testing.T) {
	for _, workers := range []int{1, 2} {
		t.Run(fmt.Sprintf("workers_%d", workers), func(t *testing.T) {
			testSchedulerCancellationDoesNotRunQueuedJobsOrBlockWorkers(t, workers)
		})
	}
}

func testSchedulerCancellationDoesNotRunQueuedJobsOrBlockWorkers(t *testing.T, workers int) {
	started := make(chan struct{}, workers)
	release := make(chan struct{})
	var calls atomic.Int32
	collector := collectorFunc(func(ctx context.Context, _ string) ([]series.Sample, error) {
		if calls.Add(1) <= int32(workers) {
			started <- struct{}{}
			<-release // deliberately released only after Run has observed cancellation
		}
		return nil, ctx.Err()
	})
	clock := &fakeClock{now: time.Now()}
	tasks := make([]Task, workers*2)
	for i := range tasks {
		tasks[i] = Task{ID: fmt.Sprintf("task-%d", i), Target: "synthetic", Interval: time.Second, Timeout: time.Second, Collector: collector}
	}
	s := &Scheduler{Tasks: tasks, Sink: &testSink{}, Workers: workers, Clock: clock}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	for i := 0; i < workers; i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatalf("only %d of %d workers started a collector", i, workers)
		}
	}
	// Give the scheduler time to fill its bounded job queue behind occupied workers.
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case <-done:
		t.Fatal("Run returned before the in-flight collector was released")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(150 * time.Millisecond):
		t.Fatal("Run remained blocked while workers drained after cancellation")
	}
	if got := calls.Load(); got != int32(workers) {
		t.Fatalf("queued collector ran after cancellation: calls=%d workers=%d", got, workers)
	}
}

type collectorFunc func(context.Context, string) ([]series.Sample, error)

func (f collectorFunc) Collect(ctx context.Context, target string) ([]series.Sample, error) {
	return f(ctx, target)
}

func TestSchedulerObserverDistinguishesCollectorFromStorageFailure(t *testing.T) {
	for _, test := range []struct {
		name         string
		collector    *testCollector
		sink         Sink
		collectionOK bool
	}{
		{name: "collector", collector: &testCollector{fail: true}, sink: &testSink{}, collectionOK: false},
		{name: "storage", collector: &testCollector{}, sink: errorSink{}, collectionOK: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			results := make(chan bool, 1)
			s := &Scheduler{Tasks: []Task{{ID: "test", Target: "synthetic", Interval: time.Second, Timeout: 200 * time.Millisecond, Collector: test.collector}}, Sink: test.sink, Workers: 1, OnResult: func(_ Task, _ time.Time, ok bool) { results <- ok }}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- s.Run(ctx) }()
			select {
			case got := <-results:
				if got != test.collectionOK {
					t.Fatalf("collection result=%t, want %t", got, test.collectionOK)
				}
			case <-time.After(time.Second):
				t.Fatal("scheduler did not report outcome")
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			status := s.Status()["test"]
			if status.CollectorError != !test.collectionOK || status.StorageError != (test.name == "storage") {
				t.Fatalf("collector/storage state conflated: %+v", status)
			}
		})
	}
}

func TestSchedulerWritesRepeatedCollectorFailuresToIncidentJournal(t *testing.T) {
	journal, err := alerts.NewFileJournal(t.TempDir() + "/incidents.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	processor, err := alerts.New(nil, journal)
	if err != nil {
		t.Fatal(err)
	}
	s := &Scheduler{
		Tasks: []Task{{ID: "synthetic-http", Target: "synthetic-device", Interval: time.Second, Timeout: 200 * time.Millisecond, Collector: &testCollector{fail: true}}},
		Sink:  &testSink{}, Workers: 1,
		OnResult: func(task Task, at time.Time, collectionOK bool) {
			if err := processor.CollectorResult(task.Target, task.ID, !collectionOK, at); err != nil {
				t.Errorf("record collector incident: %v", err)
			}
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	deadline := time.After(5 * time.Second)
	for len(processor.Active()) != 1 {
		select {
		case <-deadline:
			cancel()
			<-done
			t.Fatal("repeated collector failures did not open an incident")
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	items, err := journal.Read()
	if err != nil || len(items) != 1 || items[0].Action != "opened" || items[0].Incident.Collector != "synthetic-http" {
		t.Fatalf("unexpected collector journal history: %+v %v", items, err)
	}
}

func TestDeviceStatusesSeparateCollectorStorageAndMissingData(t *testing.T) {
	now := time.Date(2026, 12, 10, 22, 0, 0, 0, time.UTC)
	s := &Scheduler{Tasks: []Task{
		{ID: "fresh", Target: "available", Interval: time.Minute},
		{ID: "flaky", Target: "degraded", Interval: time.Minute},
		{ID: "old", Target: "unavailable", Interval: time.Minute},
		{ID: "empty", Target: "unknown", Interval: time.Minute},
		{ID: "sink", Target: "storage-error", Interval: time.Minute},
	}}
	s.status = map[string]Status{
		"fresh": {LastRun: now.Add(-time.Second), LastSuccess: now.Add(-time.Second), SampleCount: 2},
		"flaky": {LastRun: now.Add(-time.Second), LastSuccess: now.Add(-time.Minute), Failures: 1, CollectorError: true, SampleCount: 2},
		"old":   {LastRun: now.Add(-7 * time.Minute), LastSuccess: now.Add(-7 * time.Minute), SampleCount: 2},
		"empty": {LastRun: now.Add(-time.Second), LastSuccess: now.Add(-time.Second)},
		"sink":  {LastRun: now.Add(-time.Second), LastSuccess: now.Add(-time.Second), Failures: 1, StorageError: true, SampleCount: 2},
	}
	got := s.DeviceStatuses(now)
	for target, want := range map[string]DeviceState{
		"available": DeviceAvailable, "degraded": DeviceDegraded,
		"unavailable": DeviceUnavailable, "unknown": DeviceUnknown,
		"storage-error": DeviceAvailable,
	} {
		if got[target].State != want {
			t.Errorf("target %q state=%q, want %q (%+v)", target, got[target].State, want, got[target])
		}
	}
	if got["degraded"].Failed != 1 || got["storage-error"].Failed != 0 {
		t.Fatalf("collector failures were not kept distinct from storage errors: %+v", got)
	}
}

type parallelCollector struct {
	active atomic.Int32
	peak   atomic.Int32
	calls  atomic.Int32
}

func (c *parallelCollector) Collect(ctx context.Context, _ string) ([]series.Sample, error) {
	active := c.active.Add(1)
	for {
		peak := c.peak.Load()
		if active <= peak || c.peak.CompareAndSwap(peak, active) {
			break
		}
	}
	defer c.active.Add(-1)
	c.calls.Add(1)
	select {
	case <-time.After(30 * time.Millisecond):
		return []series.Sample{{Metric: "synthetic_value", Unit: "count", Kind: series.Gauge, Time: time.Now(), Value: 1}}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestSchedulerTimeoutAndBoundedWorkers(t *testing.T) {
	c := &testCollector{wait: true}
	scheduler := &Scheduler{Tasks: []Task{{ID: "slow", Target: "synthetic", Interval: time.Second, Timeout: 50 * time.Millisecond, Collector: c}}, Sink: &testSink{}, Workers: 1}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- scheduler.Run(ctx) }()
	deadline := time.After(2 * time.Second)
	for scheduler.Status()["slow"].Failures == 0 {
		select {
		case <-deadline:
			t.Fatal("timeout failure not recorded")
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("scheduler did not stop")
	}
	if c.calls.Load() != 1 {
		t.Fatalf("expected one non-overlapping call, got %d", c.calls.Load())
	}
}

func TestRegistryRejectsReplacement(t *testing.T) {
	r := &Registry{}
	c := &testCollector{}
	if err := r.Register("synthetic", c); err != nil {
		t.Fatal(err)
	}
	if got, ok := r.Lookup("synthetic"); !ok || got != c {
		t.Fatal("registered collector not found")
	}
	if err := r.Register("synthetic", c); err == nil {
		t.Fatal("expected duplicate registration error")
	}
}

func TestSchedulerCapsConcurrentCollectors(t *testing.T) {
	c := &parallelCollector{}
	tasks := make([]Task, 4)
	for n := range tasks {
		tasks[n] = Task{ID: string(rune('a' + n)), Target: "synthetic", Interval: time.Second, Timeout: 200 * time.Millisecond, Collector: c}
	}
	s := &Scheduler{Tasks: tasks, Sink: &testSink{}, Workers: 2}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	deadline := time.After(3 * time.Second)
	for c.calls.Load() < 4 {
		select {
		case <-deadline:
			t.Fatal("all scheduled collectors did not run")
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	<-done
	if c.peak.Load() > 2 {
		t.Fatalf("worker cap exceeded: %d", c.peak.Load())
	}
}

func TestSchedulerUsesFakeClockForIntervals(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	collector := &testCollector{}
	sink := &testSink{}
	s := &Scheduler{Tasks: []Task{{ID: "clocked", Target: "synthetic", Interval: time.Second, Timeout: 500 * time.Millisecond, Collector: collector}}, Sink: sink, Workers: 1, Clock: clock}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	deadline := time.After(time.Second)
	for {
		clock.mu.Lock()
		ready := len(clock.tickers) > 0
		clock.mu.Unlock()
		if ready {
			break
		}
		select {
		case <-deadline:
			t.Fatal("scheduler ticker not initialized")
		case <-time.After(time.Millisecond):
		}
	}
	clock.Advance(0)
	waitFor(t, func() bool { return sink.calls.Load() == 1 })
	clock.Advance(500 * time.Millisecond)
	time.Sleep(10 * time.Millisecond)
	if got := collector.calls.Load(); got != 1 {
		t.Fatalf("task ran before interval: %d", got)
	}
	clock.Advance(600 * time.Millisecond)
	waitFor(t, func() bool { return sink.calls.Load() == 2 })
	cancel()
	<-done
}

func TestSchedulerBackoffAppliesToImmediateRetry(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	collector := &testCollector{fail: true}
	s := &Scheduler{Tasks: []Task{{ID: "retry", Target: "synthetic", Interval: time.Second, Timeout: 500 * time.Millisecond, Collector: collector}}, Sink: &testSink{}, Workers: 1, Clock: clock}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	waitFor(t, func() bool { return s.Status()["retry"].Failures == 1 })
	clock.Advance(time.Second)
	time.Sleep(20 * time.Millisecond)
	if got := collector.calls.Load(); got != 1 {
		cancel()
		<-done
		t.Fatalf("retry ignored exponential backoff: calls=%d after 1s", got)
	}
	clock.Advance(time.Second)
	waitFor(t, func() bool { return collector.calls.Load() == 2 })
	cancel()
	<-done
}

func TestSchedulerSkipsMissedIntervalsInsteadOfBursting(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	c := collectorFunc(func(ctx context.Context, _ string) ([]series.Sample, error) {
		if calls.Add(1) == 1 {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return []series.Sample{{Metric: "synthetic_value", Unit: "count", Kind: series.Gauge, Time: clock.Now(), Value: 1}}, nil
	})
	s := &Scheduler{Tasks: []Task{{ID: "slow", Target: "synthetic", Interval: time.Second, Timeout: time.Second, Collector: c}}, Sink: &testSink{}, Workers: 1, Clock: clock}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("collector did not start")
	}
	clock.Advance(5 * time.Second)
	close(release)
	waitFor(t, func() bool { return !s.Status()["slow"].Running && s.Status()["slow"].LastRun.After(time.Time{}) })
	if got := s.Status()["slow"].MissedRuns; got != 5 {
		t.Fatalf("missed intervals not accounted: %d", got)
	}
	clock.Advance(time.Second)
	waitFor(t, func() bool { return calls.Load() == 2 })
	cancel()
	<-done
}

func TestSchedulerReportsFullQueue(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	started := make(chan struct{})
	release := make(chan struct{})
	first := collectorFunc(func(ctx context.Context, _ string) ([]series.Sample, error) {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return nil, errors.New("released")
	})
	quick := &testCollector{}
	tasks := []Task{{ID: "first", Target: "synthetic", Interval: time.Second, Timeout: time.Second, Collector: first}, {ID: "queued", Target: "synthetic", Interval: time.Second, Timeout: time.Second, Collector: quick}, {ID: "saturated", Target: "synthetic", Interval: time.Second, Timeout: time.Second, Collector: quick}}
	s := &Scheduler{Tasks: tasks, Sink: &testSink{}, Workers: 1, Clock: clock}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("first task did not start")
	}
	waitFor(t, func() bool { return s.Status()["saturated"].QueueSaturated > 0 })
	cancel()
	close(release)
	<-done
}

func TestSchedulerReportsQueueLag(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	firstStarted := make(chan struct{})
	queuedStarted := make(chan struct{})
	release := make(chan struct{})
	first := collectorFunc(func(ctx context.Context, _ string) ([]series.Sample, error) {
		select {
		case <-firstStarted:
		default:
			close(firstStarted)
		}
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return []series.Sample{{Metric: "synthetic_value", Unit: "count", Kind: series.Gauge, Time: clock.Now(), Value: 1}}, nil
	})
	queued := collectorFunc(func(ctx context.Context, _ string) ([]series.Sample, error) {
		close(queuedStarted)
		return []series.Sample{{Metric: "synthetic_value", Unit: "count", Kind: series.Gauge, Time: clock.Now(), Value: 1}}, nil
	})
	quick := &testCollector{}
	tasks := []Task{
		{ID: "first", Target: "synthetic", Interval: time.Minute, Timeout: 30 * time.Second, Collector: first},
		{ID: "queued", Target: "synthetic", Interval: time.Minute, Timeout: 30 * time.Second, Collector: queued},
		{ID: "saturated", Target: "synthetic", Interval: time.Minute, Timeout: 30 * time.Second, Collector: quick},
	}
	s := &Scheduler{Tasks: tasks, Sink: &testSink{}, Workers: 1, Clock: clock}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("first collector did not start")
	}
	clock.Advance(100 * time.Millisecond)
	waitFor(t, func() bool { return s.Status()["saturated"].QueueSaturated > 0 })
	clock.Advance(5 * time.Second)
	close(release)
	select {
	case <-queuedStarted:
	case <-time.After(time.Second):
		t.Fatal("queued collector did not start")
	}
	waitFor(t, func() bool {
		status := s.Status()["queued"]
		encoded, err := json.Marshal(status)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]any
		if err := json.Unmarshal(encoded, &fields); err != nil {
			t.Fatal(err)
		}
		lag, ok := fields["queue_lag_ms"].(float64)
		return ok && lag >= 5000 && !status.Running
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestSlowResultHandlerDoesNotBlockScheduledCollection(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	callbackEntered := make(chan struct{})
	releaseCallback := make(chan struct{})
	var callbackBlocked atomic.Bool
	var callbackFinished atomic.Bool
	var fastCalls atomic.Int32
	slow := &testCollector{}
	fastStarted := make(chan struct{}, 4)
	fastCollector := collectorFunc(func(ctx context.Context, _ string) ([]series.Sample, error) {
		fastCalls.Add(1)
		select {
		case <-callbackEntered:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		fastStarted <- struct{}{}
		return []series.Sample{{Metric: "synthetic_value", Unit: "count", Kind: series.Gauge, Time: clock.Now(), Value: 1}}, nil
	})
	s := &Scheduler{
		Tasks: []Task{
			{ID: "slow-journal", Target: "synthetic", Interval: time.Second, Timeout: 500 * time.Millisecond, Collector: slow},
			{ID: "fast-collector", Target: "synthetic", Interval: time.Second, Timeout: 500 * time.Millisecond, Collector: fastCollector},
		},
		Sink: &testSink{}, Workers: 2, Clock: clock,
		OnResult: func(task Task, _ time.Time, _ bool) {
			if task.ID == "slow-journal" && callbackBlocked.CompareAndSwap(false, true) {
				close(callbackEntered)
				<-releaseCallback
				callbackFinished.Store(true)
			}
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	defer func() {
		close(releaseCallback)
		cancel()
		select {
		case <-done:
			if !callbackFinished.Load() {
				t.Error("scheduler returned before draining the queued result callback")
			}
		case <-time.After(time.Second):
			t.Error("scheduler did not stop after releasing the result handler")
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	waitFor(t, func() bool { return callbackBlocked.Load() })
	select {
	case <-fastStarted:
	case <-time.After(time.Second):
		t.Fatal("fast collector did not complete its first run")
	}
	waitFor(t, func() bool {
		status := s.Status()["fast-collector"]
		return !status.Running && !status.LastRun.IsZero()
	})
	clock.Advance(time.Second)
	waitFor(t, func() bool { return fastCalls.Load() >= 2 })
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.After(time.Second)
	for !condition() {
		select {
		case <-deadline:
			t.Fatal("condition not reached")
		case <-time.After(time.Millisecond):
		}
	}
}

func TestSchedulerReloadPreservesUnchangedNextRunAndRejectsInvalidTasks(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	steady := &testCollector{}
	added := &testCollector{}
	first := Task{ID: "steady", Target: "synthetic", Interval: time.Second, Timeout: 500 * time.Millisecond, Collector: steady, ConfigFingerprint: "steady-v1"}
	s := &Scheduler{Tasks: []Task{first}, Sink: &testSink{}, Workers: 1, Clock: clock}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("scheduler did not stop")
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	waitFor(t, func() bool { return steady.calls.Load() == 1 })

	invalid := first
	invalid.Interval = 0
	if err := s.Reload(ctx, []Task{invalid}); err == nil {
		t.Fatal("accepted an invalid configuration")
	}
	if err := s.ReloadWith(ctx, []Task{first, {ID: "added", Target: "synthetic", Interval: time.Second, Timeout: 500 * time.Millisecond, Collector: added, ConfigFingerprint: "added-v1"}}, func() error { return errors.New("synthetic commit failure") }); err == nil {
		t.Fatal("accepted a failed reload commit hook")
	}
	if got := added.calls.Load(); got != 0 {
		t.Fatalf("failed commit hook installed new tasks: calls=%d", got)
	}
	if err := s.Reload(ctx, []Task{first, {ID: "added", Target: "synthetic", Interval: time.Second, Timeout: 500 * time.Millisecond, Collector: added, ConfigFingerprint: "added-v1"}}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(0)
	waitFor(t, func() bool { return added.calls.Load() == 1 })
	if got := steady.calls.Load(); got != 1 {
		t.Fatalf("unchanged collector ran again immediately after reload: calls=%d", got)
	}
	clock.Advance(time.Second - time.Nanosecond)
	time.Sleep(20 * time.Millisecond)
	if got := steady.calls.Load(); got != 1 {
		t.Fatalf("unchanged collector lost its original schedule: calls=%d", got)
	}
	clock.Advance(time.Millisecond)
	waitFor(t, func() bool { return steady.calls.Load() == 2 })
}

func TestSchedulerReloadWaitsForFinalResultAfterAcceptingRequest(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	initial := Task{ID: "initial", Target: "synthetic", Interval: time.Second, Timeout: 500 * time.Millisecond, Collector: &testCollector{}, ConfigFingerprint: "initial-v1"}
	replacement := Task{ID: "replacement", Target: "synthetic", Interval: time.Second, Timeout: 500 * time.Millisecond, Collector: &testCollector{}, ConfigFingerprint: "replacement-v1"}
	s := &Scheduler{Tasks: []Task{initial}, Sink: &testSink{}, Workers: 1, Clock: clock}
	runCtx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(runCtx) }()
	defer func() {
		stop()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("scheduler did not stop")
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })

	reloadCtx, cancelReload := context.WithCancel(context.Background())
	defer cancelReload()
	accepted := make(chan struct{})
	releaseCommit := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseCommit) }) }
	defer release()
	reloadDone := make(chan error, 1)
	go func() {
		reloadDone <- s.ReloadWith(reloadCtx, []Task{replacement}, func() error {
			close(accepted)
			<-releaseCommit
			return nil
		})
	}()
	select {
	case <-accepted:
	case <-time.After(time.Second):
		release()
		t.Fatal("scheduler did not accept the reload request")
	}
	cancelReload()
	select {
	case err := <-reloadDone:
		t.Fatalf("reload returned before accepted configuration finished: %v", err)
	case <-time.After(10 * time.Millisecond):
	}
	release()
	select {
	case err := <-reloadDone:
		if err != nil {
			t.Fatalf("accepted reload returned error after commit completed: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("accepted reload did not return its final result")
	}
	s.mu.RLock()
	got := append([]Task(nil), s.Tasks...)
	s.mu.RUnlock()
	if len(got) != 1 || got[0].ID != "replacement" {
		t.Fatalf("accepted reload did not install replacement: %+v", got)
	}
}

type gateCollector struct {
	calls     atomic.Int32
	active    atomic.Int32
	maxActive atomic.Int32
	started   chan int
	release   <-chan struct{}
}

func (c *gateCollector) Collect(context.Context, string) ([]series.Sample, error) {
	call := c.calls.Add(1)
	active := c.active.Add(1)
	for maximum := c.maxActive.Load(); active > maximum && !c.maxActive.CompareAndSwap(maximum, active); maximum = c.maxActive.Load() {
	}
	if c.started != nil {
		c.started <- int(call)
	}
	if call == 1 && c.release != nil {
		<-c.release // deliberately ignores cancellation until the test releases it
	}
	c.active.Add(-1)
	return []series.Sample{{Metric: "synthetic_value", Unit: "count", Kind: series.Gauge, Labels: map[string]string{"source": "test"}, Time: time.Now(), Value: 1}}, nil
}

func TestSchedulerReloadWaitsForChangedCollectorBeforeStartingReplacement(t *testing.T) {
	clock := &fakeClock{now: time.Now()}
	started := make(chan int, 4)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseOld := func() { releaseOnce.Do(func() { close(release) }) }
	oldCollector := &gateCollector{started: started, release: release}
	newCollector := &gateCollector{started: started}
	oldTask := Task{ID: "reloadable", Target: "synthetic", Interval: time.Second, Timeout: time.Second, Collector: oldCollector, ConfigFingerprint: "v1"}
	s := &Scheduler{Tasks: []Task{oldTask}, Sink: &testSink{}, Workers: 1, Clock: clock}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	defer func() {
		cancel()
		releaseOld()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("scheduler did not stop")
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("old collector did not start")
	}
	newTask := oldTask
	newTask.Collector = newCollector
	newTask.ConfigFingerprint = "v2"
	if err := s.Reload(ctx, []Task{newTask}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(0)
	time.Sleep(20 * time.Millisecond)
	if got := newCollector.calls.Load(); got != 0 {
		t.Fatalf("replacement overlapped the old collector: calls=%d", got)
	}
	releaseOld()
	waitFor(t, func() bool { return oldCollector.active.Load() == 0 })
	waitFor(t, func() bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return len(s.Tasks) == 1 && s.Tasks[0].ConfigFingerprint == "v2"
	})
	clock.Advance(0)
	select {
	case call := <-started:
		if call != 1 {
			t.Fatalf("unexpected replacement call number: %d", call)
		}
	case <-time.After(time.Second):
		t.Fatal("replacement collector did not run after the old call ended")
	}
	if got := oldCollector.maxActive.Load(); got > 1 {
		t.Fatalf("old collector overlapped itself: maximum active=%d", got)
	}
}

func TestSchedulerReloadDoesNotApplyInFlightResultToChangedConfiguration(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := NewFileStateStore(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan int, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseOld := func() { releaseOnce.Do(func() { close(release) }) }
	oldCollector := &gateCollector{started: started, release: release}
	oldTask := Task{ID: "reloadable", Target: "old_target", Interval: time.Second, Timeout: time.Second, Collector: oldCollector, ConfigFingerprint: "v1"}
	callbacks := make(chan string, 2)
	s := &Scheduler{Tasks: []Task{oldTask}, Sink: &testSink{}, Workers: 1, Clock: clock, StateStore: store, OnResult: func(task Task, _ time.Time, _ bool) { callbacks <- task.ConfigFingerprint }}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	defer func() {
		cancel()
		releaseOld()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("scheduler did not stop")
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("old collector did not start")
	}
	replacement := oldTask
	replacement.Target = "new_target"
	replacement.ConfigFingerprint = "v2"
	if err := s.Reload(ctx, []Task{replacement}); err != nil {
		t.Fatal(err)
	}
	releaseOld()
	waitFor(t, func() bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		return len(s.Tasks) == 1 && s.Tasks[0].ConfigFingerprint == "v2" && oldCollector.active.Load() == 0
	})
	if status := s.Status()[replacement.ID]; status != (Status{}) {
		t.Fatalf("in-flight result from old configuration polluted replacement status: %+v", status)
	}
	select {
	case fingerprint := <-callbacks:
		t.Fatalf("in-flight result from old configuration emitted callback %q", fingerprint)
	default:
	}
	quiesceCtx, cancelQuiesce := context.WithTimeout(ctx, time.Second)
	defer cancelQuiesce()
	if err := s.Quiesce(quiesceCtx); err != nil {
		t.Fatal(err)
	}
	checkpoint, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	saved, ok := checkpoint.Task(replacement.ID)
	if !ok || saved.ConfigFingerprint != replacement.ConfigFingerprint || saved.Status != (Status{}) {
		t.Fatalf("checkpoint retained stale in-flight status: %+v, found=%v", saved, ok)
	}
}

func TestSchedulerReloadResetsStatusForChangedCollectorConfiguration(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := NewFileStateStore(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	oldTask := Task{ID: "reloadable", Target: "old_target", Interval: time.Second, Timeout: time.Second, Collector: &testCollector{}, ConfigFingerprint: "v1"}
	stableTask := Task{ID: "stable", Target: "stable_target", Interval: time.Second, Timeout: time.Second, Collector: &testCollector{}, ConfigFingerprint: "stable-v1"}
	s := &Scheduler{Tasks: []Task{oldTask, stableTask}, Sink: &testSink{}, Workers: 2, Clock: clock, StateStore: store}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("scheduler did not stop")
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	waitFor(t, func() bool {
		status := s.Status()[oldTask.ID]
		stable := s.Status()[stableTask.ID]
		return !status.LastSuccess.IsZero() && status.SampleCount == 1 && !stable.LastSuccess.IsZero() && stable.SampleCount == 1
	})
	stableStatus := s.Status()[stableTask.ID]

	newTask := oldTask
	newTask.Target = "new_target"
	newTask.ConfigFingerprint = "v2"
	if err := s.Reload(ctx, []Task{newTask, stableTask}); err != nil {
		t.Fatal(err)
	}
	if status := s.Status()[newTask.ID]; status != (Status{}) {
		t.Fatalf("changed collector retained status from the old configuration: %+v", status)
	}
	if status := s.Status()[stableTask.ID]; status != stableStatus {
		t.Fatalf("unchanged collector status changed during reload: before=%+v after=%+v", stableStatus, status)
	}
	quiesceCtx, cancelQuiesce := context.WithTimeout(ctx, time.Second)
	defer cancelQuiesce()
	if err := s.Quiesce(quiesceCtx); err != nil {
		t.Fatal(err)
	}
	checkpoint, err := store.Load()
	if err != nil {
		t.Fatal(err)
	}
	changedCheckpoint, ok := checkpoint.Task(newTask.ID)
	if !ok || changedCheckpoint.ConfigFingerprint != newTask.ConfigFingerprint || changedCheckpoint.Status != (Status{}) {
		t.Fatalf("checkpoint retained stale status after reload: %+v, found=%v", changedCheckpoint, ok)
	}
	stableCheckpoint, ok := checkpoint.Task(stableTask.ID)
	if !ok || stableCheckpoint.Status != stableStatus {
		t.Fatalf("checkpoint did not preserve unchanged collector status: %+v, found=%v", stableCheckpoint, ok)
	}
}

func TestSchedulerQuiesceWaitsForCollectorsAndWritesCheckpoint(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := NewFileStateStore(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan int, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseOld := func() { releaseOnce.Do(func() { close(release) }) }
	collector := &gateCollector{started: started, release: release}
	task := Task{ID: "handoff", Target: "synthetic", Interval: time.Second, Timeout: time.Second, Collector: collector, ConfigFingerprint: "handoff-v1"}
	s := &Scheduler{Tasks: []Task{task}, Sink: &testSink{}, Workers: 1, Clock: clock, StateStore: store}
	runCtx, cancelRun := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(runCtx) }()
	defer func() {
		cancelRun()
		releaseOld()
		select {
		case <-runDone:
		case <-time.After(time.Second):
			t.Error("scheduler did not stop")
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("collector did not start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	quiesced := make(chan error, 1)
	go func() { quiesced <- s.Quiesce(ctx) }()
	select {
	case err := <-quiesced:
		t.Fatalf("quiesce returned before active collection finished: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	releaseOld()
	select {
	case err := <-quiesced:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("quiesce did not finish after collection")
	}
	checkpoint, err := store.Load()
	if err != nil || len(checkpoint.Tasks) != 1 || checkpoint.Tasks[0].ID != "handoff" || checkpoint.Tasks[0].Status.Running {
		t.Fatalf("invalid handoff checkpoint: %+v %v", checkpoint, err)
	}
	state := checkpoint.Tasks[0].Status
	if !state.LastRun.Equal(clock.Now()) || !state.LastSuccess.Equal(clock.Now()) || state.SampleCount != 1 || state.CollectorError || state.StorageError {
		t.Fatalf("checkpoint omitted the final in-flight result: %+v", state)
	}
	if !checkpoint.Tasks[0].NextRun.After(clock.Now()) || checkpoint.Tasks[0].Backoff != task.Interval {
		t.Fatalf("checkpoint did not preserve the next schedule after the final result: %+v", checkpoint.Tasks[0])
	}
	clock.Advance(5 * time.Second)
	time.Sleep(20 * time.Millisecond)
	if got := collector.calls.Load(); got != 1 {
		t.Fatalf("quiesced scheduler started new work: calls=%d", got)
	}
}

func TestSchedulerResumesAfterQuiesceContextExpires(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := NewFileStateStore(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	checkpointPath := filepath.Join(dir, "state.json")
	started := make(chan int, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCollector := func() { releaseOnce.Do(func() { close(release) }) }
	collector := &gateCollector{started: started, release: release}
	task := Task{ID: "handoff", Target: "synthetic", Interval: time.Second, Timeout: time.Second, Collector: collector}
	s := &Scheduler{Tasks: []Task{task}, Sink: &testSink{}, Workers: 1, Clock: clock, StateStore: store}
	runCtx, cancelRun := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(runCtx) }()
	defer func() {
		cancelRun()
		releaseCollector()
		select {
		case <-runDone:
		case <-time.After(time.Second):
			t.Error("scheduler did not stop")
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	select {
	case call := <-started:
		if call != 1 {
			t.Fatalf("first collection call=%d, want 1", call)
		}
	case <-time.After(time.Second):
		t.Fatal("collector did not start")
	}

	quiesceCtx, cancelQuiesce := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelQuiesce()
	if err := s.Quiesce(quiesceCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("quiesce error=%v, want deadline exceeded", err)
	}
	releaseCollector()

	deadline := time.After(time.Second)
	for {
		select {
		case call := <-started:
			if call == 2 {
				if _, err := os.Stat(checkpointPath); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("canceled quiesce unexpectedly left a checkpoint: stat error=%v", err)
				}
				return
			}
		case <-time.After(5 * time.Millisecond):
			clock.Advance(time.Second)
		case <-deadline:
			t.Fatal("scheduler did not resume collection after quiesce timed out")
		}
	}
}

func TestSchedulerQuiesceRequiresPersistentStateStore(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	s := &Scheduler{
		Tasks:   []Task{{ID: "checkpoint", Target: "synthetic", Interval: time.Second, Timeout: time.Second, Collector: &testCollector{}}},
		Sink:    &testSink{},
		Workers: 1,
		Clock:   clock,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("scheduler did not stop")
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	if err := s.Quiesce(context.Background()); err == nil {
		t.Fatal("quiesce reported success without a persistent state store")
	}
}

func TestSchedulerRemainsQuiescedAfterCheckpointWriteFailure(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	collector := &testCollector{}
	s := &Scheduler{
		Tasks:      []Task{{ID: "checkpoint", Target: "synthetic", Interval: time.Second, Timeout: time.Second, Collector: collector}},
		Sink:       &testSink{},
		Workers:    1,
		Clock:      clock,
		StateStore: failingStateStore{},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("scheduler did not stop")
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	if err := s.Quiesce(context.Background()); err == nil {
		t.Fatal("quiesce ignored checkpoint write failure")
	}
	clock.Advance(2 * time.Second)
	time.Sleep(20 * time.Millisecond)
	if got := collector.calls.Load(); got != 0 {
		t.Fatalf("scheduler dispatched work after failed handoff checkpoint: calls=%d", got)
	}
}

func TestSchedulerRestoresUnchangedNextRunFromCheckpoint(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := NewFileStateStore(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	firstCollector := &testCollector{}
	task := Task{ID: "steady", Target: "synthetic", Interval: time.Second, Timeout: 500 * time.Millisecond, Collector: firstCollector, ConfigFingerprint: "steady-v1"}
	first := &Scheduler{Tasks: []Task{task}, Sink: &testSink{}, Workers: 1, Clock: clock, StateStore: store}
	ctx, cancel := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() { firstDone <- first.Run(ctx) }()
	firstFinished := false
	defer func() {
		if !firstFinished {
			cancel()
			select {
			case <-firstDone:
			case <-time.After(time.Second):
				t.Error("first scheduler did not stop")
			}
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	waitFor(t, func() bool { return firstCollector.calls.Load() == 1 })
	if err := first.Quiesce(context.Background()); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	firstFinished = true
	clock.Advance(500 * time.Millisecond)
	secondCollector := &testCollector{}
	second := &Scheduler{Tasks: []Task{{ID: task.ID, Target: task.Target, Interval: task.Interval, Timeout: task.Timeout, Collector: secondCollector, ConfigFingerprint: task.ConfigFingerprint}}, Sink: &testSink{}, Workers: 1, Clock: clock, StateStore: store}
	ctx2, cancel2 := context.WithCancel(context.Background())
	secondDone := make(chan error, 1)
	go func() { secondDone <- second.Run(ctx2) }()
	defer func() {
		cancel2()
		select {
		case <-secondDone:
		case <-time.After(time.Second):
			t.Error("restarted scheduler did not stop")
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 1 })
	clock.Advance(499 * time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	if got := secondCollector.calls.Load(); got != 0 {
		t.Fatalf("restored task ran before its saved due time: calls=%d", got)
	}
	clock.Advance(501 * time.Millisecond)
	deadline := time.After(time.Second)
	for secondCollector.calls.Load() != 1 {
		select {
		case <-deadline:
			checkpoint, err := store.Load()
			t.Fatalf("restored task did not run: now=%s checkpoint=%+v err=%v status=%+v", clock.Now(), checkpoint, err, second.Status())
		case <-time.After(time.Millisecond):
		}
	}
}

func TestSchedulerRecordsMissedRunsFromCheckpointBeforeCollectionResult(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clock := &fakeClock{now: now}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := NewFileStateStore(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	task := Task{ID: "restored", Target: "synthetic", Interval: time.Second, Timeout: 900 * time.Millisecond, Collector: &testCollector{wait: true}, ConfigFingerprint: "restored-v1"}
	if err := store.Save(Checkpoint{Version: SchedulerStateSchemaVersion, SavedAt: now.Add(-10 * time.Second), Tasks: []TaskCheckpoint{{
		ID: task.ID, ConfigFingerprint: task.ConfigFingerprint, NextRun: now.Add(-3 * time.Second), Backoff: time.Second, Status: Status{MissedRuns: 4},
	}}}); err != nil {
		t.Fatal(err)
	}
	scheduler := &Scheduler{Tasks: []Task{task}, Sink: &testSink{}, Workers: 1, Clock: clock, StateStore: store}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- scheduler.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("scheduler did not stop")
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	clock.Advance(0)
	waitFor(t, func() bool { return scheduler.Status()[task.ID].Running })
	if got := scheduler.Status()[task.ID].MissedRuns; got != 7 {
		t.Fatalf("missed runs after restoring overdue task=%d want 7 before collection result", got)
	}
}

func TestSchedulerIgnoresCheckpointSavedInTheFuture(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clock := &fakeClock{now: now}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := NewFileStateStore(filepath.Join(dir, "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	task := Task{ID: "restored", Target: "synthetic", Interval: time.Second, Timeout: 900 * time.Millisecond, Collector: &testCollector{}, ConfigFingerprint: "restored-v1"}
	future := now.Add(time.Minute)
	if err := store.Save(Checkpoint{Version: SchedulerStateSchemaVersion, SavedAt: future, Tasks: []TaskCheckpoint{{
		ID: task.ID, ConfigFingerprint: task.ConfigFingerprint, NextRun: future.Add(30 * time.Second), Backoff: time.Second,
		Status: Status{LastRun: future, LastSuccess: future, SampleCount: 1},
	}}}); err != nil {
		t.Fatal(err)
	}
	scheduler := &Scheduler{Tasks: []Task{task}, Sink: &testSink{}, Workers: 1, Clock: clock, StateStore: store}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- scheduler.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("scheduler did not stop")
		}
	}()
	waitFor(t, func() bool { clock.mu.Lock(); defer clock.mu.Unlock(); return len(clock.tickers) > 0 })
	if got := scheduler.Status()[task.ID]; got.LastSuccess.After(now) || got.SampleCount != 0 {
		t.Fatalf("scheduler restored a future-dated checkpoint status: %+v", got)
	}
	clock.Advance(0)
	waitFor(t, func() bool { return task.Collector.(*testCollector).calls.Load() == 1 })
}

func TestSaturatingAddUint64(t *testing.T) {
	maximum := ^uint64(0)
	cases := []struct {
		current uint64
		add     uint64
		want    uint64
	}{
		{current: 10, add: 2, want: 12},
		{current: maximum - 1, add: 1, want: maximum},
		{current: maximum, add: 1, want: maximum},
	}
	for _, test := range cases {
		if got := saturatingAddUint64(test.current, test.add); got != test.want {
			t.Errorf("saturatingAddUint64(%d, %d)=%d want %d", test.current, test.add, got, test.want)
		}
	}
}
