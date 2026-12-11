// Package engine runs bounded, context-aware collector jobs.
package engine

import (
	"context"
	"errors"
	"math/rand/v2"
	"regexp"
	"sync"
	"time"

	"github.com/Boym323/HomeMonitor/internal/series"
)

type Collector interface {
	Collect(context.Context, string) ([]series.Sample, error)
}
type Sink interface {
	Write(context.Context, []series.Sample) error
}
type Task struct {
	ID        string
	Target    string
	Interval  time.Duration
	Timeout   time.Duration
	Collector Collector
}
type Status struct {
	LastRun        time.Time `json:"last_run,omitempty"`
	LastSuccess    time.Time `json:"last_success,omitempty"`
	QueueLagMS     int64     `json:"queue_lag_ms"`
	Failures       uint64    `json:"failures"`
	Running        bool      `json:"running"`
	CollectorError bool      `json:"collector_error"`
	StorageError   bool      `json:"storage_error"`
	SampleCount    int       `json:"sample_count"`
	MissedRuns     uint64    `json:"missed_runs"`
	QueueSaturated uint64    `json:"queue_saturated"`
}

type DeviceState string

const (
	DeviceUnknown     DeviceState = "unknown"
	DeviceAvailable   DeviceState = "available"
	DeviceDegraded    DeviceState = "degraded"
	DeviceUnavailable DeviceState = "unavailable"
)

type DeviceStatus struct {
	State       DeviceState `json:"state"`
	Collectors  int         `json:"collectors"`
	Failed      int         `json:"failed_collectors"`
	LastSuccess time.Time   `json:"last_success,omitempty"`
}

type Ticker interface {
	C() <-chan time.Time
	Stop()
}
type Clock interface {
	Now() time.Time
	NewTicker(time.Duration) Ticker
}
type realClock struct{}
type realTicker struct{ ticker *time.Ticker }

func (realClock) Now() time.Time                   { return time.Now() }
func (realClock) NewTicker(d time.Duration) Ticker { return realTicker{ticker: time.NewTicker(d)} }
func (t realTicker) C() <-chan time.Time           { return t.ticker.C }
func (t realTicker) Stop()                         { t.ticker.Stop() }

type Scheduler struct {
	Tasks    []Task
	Sink     Sink
	Workers  int
	Jitter   time.Duration
	Clock    Clock
	OnResult func(Task, time.Time, bool)
	mu       sync.RWMutex
	status   map[string]Status
}

type result struct {
	index        int
	scheduled    time.Time
	err          error
	at           time.Time
	sampleCount  int
	collectionOK bool
	storageError bool
}
type job struct {
	index     int
	scheduled time.Time
}

var moduleName = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)

// Registry keeps collector modules explicit and rejects accidental replacement.
type Registry struct {
	mu      sync.RWMutex
	modules map[string]Collector
}

func (r *Registry) Register(name string, collector Collector) error {
	if !moduleName.MatchString(name) || collector == nil {
		return errors.New("collector name and implementation are required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.modules == nil {
		r.modules = make(map[string]Collector)
	}
	if _, exists := r.modules[name]; exists {
		return errors.New("collector module already registered")
	}
	r.modules[name] = collector
	return nil
}
func (r *Registry) Lookup(name string) (Collector, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	collector, ok := r.modules[name]
	return collector, ok
}

func (s *Scheduler) Status() map[string]Status {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]Status, len(s.status))
	for k, v := range s.status {
		out[k] = v
	}
	return out
}

// DeviceStatus summarizes recent collector outcomes per target. A missing
// sample is never treated as a zero-valued measurement.
func (s *Scheduler) DeviceStatuses(now time.Time) map[string]DeviceStatus {
	type aggregate struct {
		status         DeviceStatus
		recentData     bool
		historicalData bool
		stale          bool
		attempted      int
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	byTarget := make(map[string]*aggregate)
	for _, task := range s.Tasks {
		entry := byTarget[task.Target]
		if entry == nil {
			entry = &aggregate{status: DeviceStatus{State: DeviceUnknown}}
			byTarget[task.Target] = entry
		}
		entry.status.Collectors++
		state := s.status[task.ID]
		if !state.LastRun.IsZero() {
			entry.attempted++
		}
		if state.CollectorError && !state.LastRun.IsZero() {
			entry.status.Failed++
		}
		if state.SampleCount > 0 && !state.LastSuccess.IsZero() {
			entry.historicalData = true
			if state.LastSuccess.After(entry.status.LastSuccess) {
				entry.status.LastSuccess = state.LastSuccess
			}
			staleAfter := max(5*time.Minute, 2*task.Interval)
			if now.Sub(state.LastSuccess) <= staleAfter {
				entry.recentData = true
			} else if now.Sub(state.LastSuccess) > staleAfter {
				entry.stale = true
			}
		}
	}
	out := make(map[string]DeviceStatus, len(byTarget))
	for target, entry := range byTarget {
		switch {
		case entry.recentData && (entry.status.Failed > 0 || entry.stale):
			entry.status.State = DeviceDegraded
		case entry.recentData:
			entry.status.State = DeviceAvailable
		case entry.historicalData:
			entry.status.State = DeviceUnavailable
		case entry.attempted > 0 && entry.status.Failed == entry.status.Collectors:
			entry.status.State = DeviceUnavailable
		}
		out[target] = entry.status
	}
	return out
}

func (s *Scheduler) Run(ctx context.Context) error {
	if s.Sink == nil || len(s.Tasks) == 0 || len(s.Tasks) > 512 {
		return errors.New("scheduler needs 1..512 tasks and a sink")
	}
	if s.Workers < 1 || s.Workers > 128 {
		return errors.New("worker count must be 1..128")
	}
	if s.Jitter < 0 || s.Jitter > time.Minute {
		return errors.New("jitter must be between zero and one minute")
	}
	seen := make(map[string]struct{}, len(s.Tasks))
	for _, t := range s.Tasks {
		if t.ID == "" || t.Target == "" || t.Collector == nil || t.Interval < time.Second || t.Timeout <= 0 || t.Timeout > t.Interval {
			return errors.New("invalid scheduler task")
		}
		if s.Jitter > t.Interval/2 {
			return errors.New("jitter cannot exceed half the task interval")
		}
		if _, ok := seen[t.ID]; ok {
			return errors.New("duplicate scheduler task id")
		}
		seen[t.ID] = struct{}{}
	}
	s.mu.Lock()
	if s.status == nil {
		s.status = make(map[string]Status)
	}
	s.mu.Unlock()
	clock := s.Clock
	if clock == nil {
		clock = realClock{}
	}
	jobs := make(chan job, s.Workers)
	done := make(chan result, s.Workers)
	var workers sync.WaitGroup
	for n := 0; n < s.Workers; n++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				var j job
				select {
				case <-ctx.Done():
					return
				case next, ok := <-jobs:
					if !ok {
						return
					}
					j = next
				}
				if ctx.Err() != nil {
					return
				}
				t := s.Tasks[j.index]
				started := clock.Now()
				callCtx, cancel := context.WithTimeout(ctx, t.Timeout)
				samples, err := t.Collector.Collect(callCtx, t.Target)
				collectionOK := err == nil
				if err == nil {
					err = validateSamples(samples)
					collectionOK = err == nil
				}
				storageError := false
				if err == nil {
					err = s.Sink.Write(callCtx, samples)
					storageError = err != nil
				}
				cancel()
				select {
				case done <- result{index: j.index, scheduled: j.scheduled, err: err, at: started, sampleCount: len(samples), collectionOK: collectionOK, storageError: storageError}:
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	defer func() { close(jobs); workers.Wait() }()
	busy := make([]bool, len(s.Tasks))
	next := make([]time.Time, len(s.Tasks))
	backoff := make([]time.Duration, len(s.Tasks))
	now := clock.Now()
	for n, t := range s.Tasks {
		next[n] = now.Add(durationJitter(s.Jitter))
		backoff[n] = t.Interval
	}
	ticker := clock.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case r := <-done:
			busy[r.index] = false
			t := s.Tasks[r.index]
			now := clock.Now()
			s.mu.Lock()
			state := s.status[t.ID]
			state.LastRun = r.at
			state.QueueLagMS = max(int64(0), r.at.Sub(r.scheduled).Milliseconds())
			state.Running = false
			if r.err != nil {
				state.Failures++
				backoff[r.index] = min(backoff[r.index]*2, 15*time.Minute)
				next[r.index] = now.Add(backoff[r.index])
			} else {
				backoff[r.index] = t.Interval
				next[r.index] = r.scheduled.Add(t.Interval)
				if !next[r.index].After(now) {
					missed := uint64(now.Sub(next[r.index])/t.Interval) + 1
					state.MissedRuns += missed
					next[r.index] = next[r.index].Add(time.Duration(missed) * t.Interval)
				}
			}
			next[r.index] = next[r.index].Add(durationJitter(s.Jitter))
			state.CollectorError = !r.collectionOK
			state.StorageError = r.storageError
			if r.collectionOK {
				state.LastSuccess = r.at
				state.SampleCount = r.sampleCount
			}
			s.status[t.ID] = state
			s.mu.Unlock()
			if s.OnResult != nil {
				s.OnResult(t, r.at, r.collectionOK)
			}
		case <-ticker.C():
			now = clock.Now()
			for n := range s.Tasks {
				if busy[n] || now.Before(next[n]) {
					continue
				}
				select {
				case jobs <- job{index: n, scheduled: next[n]}:
					busy[n] = true
					t := s.Tasks[n]
					s.mu.Lock()
					state := s.status[t.ID]
					state.Running = true
					s.status[t.ID] = state
					s.mu.Unlock()
				default:
					s.mu.Lock()
					state := s.status[s.Tasks[n].ID]
					state.QueueSaturated++
					s.status[s.Tasks[n].ID] = state
					s.mu.Unlock()
				}
			}
		}
	}
}

func durationJitter(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(max)*2+1)) - max
}

func validateSamples(samples []series.Sample) error {
	return series.ValidateSamples(samples)
}
