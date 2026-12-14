// Package engine runs bounded, context-aware collector jobs.
package engine

import (
	"context"
	"errors"
	"fmt"
	"log"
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
	// ConfigFingerprint changes when the effective collector configuration changes.
	ConfigFingerprint string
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
	Tasks      []Task
	Sink       Sink
	Workers    int
	Jitter     time.Duration
	Clock      Clock
	OnResult   func(Task, time.Time, bool)
	StateStore StateStore
	mu         sync.RWMutex
	status     map[string]Status
	runMu      sync.Mutex
	reload     chan reloadRequest
	quiesce    chan quiesceRequest
	runDone    chan struct{}
}

// IsRunning reports whether Run has acquired the scheduler lifecycle lock.
func (s *Scheduler) IsRunning() bool {
	s.runMu.Lock()
	defer s.runMu.Unlock()
	return s.runDone != nil
}

type result struct {
	id           string
	generation   uint64
	task         Task
	scheduled    time.Time
	err          error
	at           time.Time
	sampleCount  int
	collectionOK bool
	storageError bool
}
type job struct {
	id         string
	generation uint64
	task       Task
	scheduled  time.Time
}
type reloadRequest struct {
	tasks       []Task
	beforeApply func() error
	response    chan error
}
type quiesceRequest struct {
	ctx      context.Context
	response chan error
}

var moduleName = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)

const maxPendingResultCallbacks = 4096

type resultCallback struct {
	task         Task
	at           time.Time
	collectionOK bool
}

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

// MaxTaskInterval returns the largest active collector interval.
func (s *Scheduler) MaxTaskInterval() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var interval time.Duration
	for _, task := range s.Tasks {
		if task.Interval > interval {
			interval = task.Interval
		}
	}
	return interval
}

// Quiesce stops assigning work, waits for current collectors to finish, and
// durably checkpoints the next planned runs. It is intended for service handoff.
func (s *Scheduler) Quiesce(ctx context.Context) error {
	if s.StateStore == nil {
		return errors.New("scheduler handoff requires a persistent state store")
	}
	s.runMu.Lock()
	ch, done := s.quiesce, s.runDone
	s.runMu.Unlock()
	if ch == nil || done == nil {
		return errors.New("scheduler is not running")
	}
	req := quiesceRequest{ctx: ctx, response: make(chan error, 1)}
	select {
	case ch <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return errors.New("scheduler is not running")
	}
	select {
	case err := <-req.response:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return errors.New("scheduler stopped")
	}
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

// Reload atomically replaces the task set after validating it. The scheduler
// keeps unchanged schedules and waits for an in-flight task with the same ID
// to finish before starting its replacement.
func (s *Scheduler) Reload(ctx context.Context, tasks []Task) error {
	return s.ReloadWith(ctx, tasks, nil)
}

// ReloadWith runs a commit hook at the scheduler's configuration boundary.
// If the hook fails, neither the task set nor its schedule is changed. Context
// cancellation can stop waiting to submit the request; after the scheduler
// accepts it, ReloadWith waits for the definitive transaction result.
func (s *Scheduler) ReloadWith(ctx context.Context, tasks []Task, beforeApply func() error) error {
	if err := s.validateTasks(tasks); err != nil {
		return err
	}
	s.runMu.Lock()
	ch, done := s.reload, s.runDone
	s.runMu.Unlock()
	if ch == nil || done == nil {
		return errors.New("scheduler is not running")
	}
	req := reloadRequest{tasks: append([]Task(nil), tasks...), beforeApply: beforeApply, response: make(chan error, 1)}
	select {
	case ch <- req:
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return errors.New("scheduler is not running")
	}
	select {
	case err := <-req.response:
		return err
	case <-done:
		select {
		case err := <-req.response:
			return err
		default:
			return errors.New("scheduler stopped")
		}
	}
}

func (s *Scheduler) validateTasks(tasks []Task) error {
	if len(tasks) == 0 || len(tasks) > 512 {
		return errors.New("scheduler needs 1..512 tasks")
	}
	seen := make(map[string]struct{}, len(tasks))
	for _, t := range tasks {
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
	return nil
}

func (s *Scheduler) Run(ctx context.Context) error {
	if s.Sink == nil {
		return errors.New("scheduler needs 1..512 tasks and a sink")
	}
	if s.Workers < 1 || s.Workers > 128 {
		return errors.New("worker count must be 1..128")
	}
	if s.Jitter < 0 || s.Jitter > time.Minute {
		return errors.New("jitter must be between zero and one minute")
	}
	if err := s.validateTasks(s.Tasks); err != nil {
		return err
	}
	s.runMu.Lock()
	if s.runDone != nil {
		s.runMu.Unlock()
		return errors.New("scheduler already running")
	}
	s.reload, s.quiesce, s.runDone = make(chan reloadRequest), make(chan quiesceRequest), make(chan struct{})
	reloadCh, quiesceCh, runDone := s.reload, s.quiesce, s.runDone
	s.runMu.Unlock()
	defer func() {
		s.runMu.Lock()
		s.reload = nil
		s.quiesce = nil
		s.runDone = nil
		close(runDone)
		s.runMu.Unlock()
	}()
	var checkpoint Checkpoint
	if s.StateStore != nil {
		var err error
		checkpoint, err = s.StateStore.Load()
		if err != nil {
			return fmt.Errorf("scheduler checkpoint unavailable: %w", err)
		}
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
	now := clock.Now()
	if checkpoint.Version == SchedulerStateSchemaVersion && checkpoint.SavedAt.After(now.Add(5*time.Second)) {
		log.Print("scheduler checkpoint timestamp is in the future; discarding restored schedule")
		checkpoint = Checkpoint{Version: SchedulerStateSchemaVersion}
	}
	jobs := make(chan job, s.Workers)
	done := make(chan result, s.Workers)
	var callbacks chan resultCallback
	var callbackWorkers sync.WaitGroup
	if s.OnResult != nil {
		callbacks = make(chan resultCallback, maxPendingResultCallbacks)
		callbackWorkers.Add(1)
		go func() {
			defer callbackWorkers.Done()
			for callback := range callbacks {
				s.OnResult(callback.task, callback.at, callback.collectionOK)
			}
		}()
	}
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
				t := j.task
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
				case done <- result{id: j.id, generation: j.generation, task: t, scheduled: j.scheduled, err: err, at: started, sampleCount: len(samples), collectionOK: collectionOK, storageError: storageError}:
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	defer func() {
		close(jobs)
		workers.Wait()
		if callbacks != nil {
			close(callbacks)
			callbackWorkers.Wait()
		}
	}()
	type taskState struct {
		task       Task
		generation uint64
		busy       bool
		next       time.Time
		backoff    time.Duration
		retired    bool
	}
	states := make(map[string]*taskState, len(s.Tasks))
	order := make([]string, 0, len(s.Tasks))
	pending := make(map[string]*taskState)
	for _, t := range s.Tasks {
		st := &taskState{task: t, generation: 1, next: now.Add(durationJitter(s.Jitter)), backoff: t.Interval}
		if saved, ok := checkpoint.Task(t.ID); ok && saved.ConfigFingerprint == t.ConfigFingerprint {
			// Checkpoints contain wall-clock deadlines without Go's monotonic
			// clock reading. Rebase the remaining delay onto this process clock.
			st.next, st.backoff = now.Add(saved.NextRun.Sub(now)), saved.Backoff
			if overdue := now.Sub(st.next); overdue >= t.Interval {
				missed := uint64(overdue / t.Interval)
				saved.Status.MissedRuns = saturatingAddUint64(saved.Status.MissedRuns, missed)
				st.next = st.next.Add(time.Duration(missed) * t.Interval)
			}
			s.mu.Lock()
			saved.Status.Running = false
			s.status[t.ID] = saved.Status
			s.mu.Unlock()
		}
		states[t.ID] = st
		order = append(order, t.ID)
	}
	updateTasks := func() {
		s.mu.Lock()
		s.Tasks = make([]Task, 0, len(order))
		active := make(map[string]bool, len(order))
		for _, id := range order {
			if st := states[id]; st != nil && !st.retired {
				s.Tasks = append(s.Tasks, st.task)
				active[id] = true
			}
		}
		for id := range s.status {
			if !active[id] {
				delete(s.status, id)
			}
		}
		s.mu.Unlock()
	}
	paused := false
	var pendingQuiesce *quiesceRequest
	tryQuiesce := func() {
		if pendingQuiesce == nil {
			return
		}
		if err := pendingQuiesce.ctx.Err(); err != nil {
			pendingQuiesce.response <- err
			pendingQuiesce = nil
			paused = false
			return
		}
		for _, st := range states {
			if st.busy {
				return
			}
		}
		var err error
		if s.StateStore != nil {
			cp := Checkpoint{Version: 1, SavedAt: clock.Now().UTC(), Tasks: make([]TaskCheckpoint, 0, len(order))}
			for _, id := range order {
				st := states[id]
				if st == nil || st.retired {
					continue
				}
				s.mu.RLock()
				status := s.status[id]
				s.mu.RUnlock()
				cp.Tasks = append(cp.Tasks, TaskCheckpoint{ID: id, ConfigFingerprint: st.task.ConfigFingerprint, NextRun: st.next, Backoff: st.backoff, Status: status})
			}
			err = s.StateStore.Save(cp)
		}
		pendingQuiesce.response <- err
		pendingQuiesce = nil
	}
	ticker := clock.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case req := <-reloadCh:
			if paused {
				req.response <- errors.New("scheduler is quiesced")
				continue
			}
			if req.beforeApply != nil {
				if err := req.beforeApply(); err != nil {
					req.response <- err
					continue
				}
			}
			newStates := make(map[string]*taskState, len(req.tasks))
			newOrder := make([]string, 0, len(req.tasks))
			newPending := make(map[string]*taskState)
			resetStatus := make([]string, 0)
			now := clock.Now()
			for _, t := range req.tasks {
				newOrder = append(newOrder, t.ID)
				old := states[t.ID]
				if old != nil && old.task.ConfigFingerprint == t.ConfigFingerprint {
					old.task = t
					old.retired = false
					newStates[t.ID] = old
				} else {
					if old != nil {
						resetStatus = append(resetStatus, t.ID)
					}
					ns := &taskState{task: t, generation: 1, next: now.Add(durationJitter(s.Jitter)), backoff: t.Interval}
					if old != nil {
						ns.generation = old.generation + 1
						if old.busy {
							old.retired = true
							newStates[t.ID] = old
							newPending[t.ID] = ns
							continue
						}
					}
					newStates[t.ID] = ns
				}
			}
			for id, old := range states {
				if _, ok := newStates[id]; !ok && old.busy {
					old.retired = true
					newPending[id] = nil
					newStates[id] = old
				}
			}
			states = newStates
			pending = newPending
			order = newOrder
			if len(resetStatus) > 0 {
				s.mu.Lock()
				for _, id := range resetStatus {
					delete(s.status, id)
				}
				s.mu.Unlock()
			}
			updateTasks()
			req.response <- nil
		case req := <-quiesceCh:
			if paused {
				req.response <- errors.New("scheduler is already quiesced")
				continue
			}
			paused = true
			pendingQuiesce = &req
			tryQuiesce()
		case r := <-done:
			st := states[r.id]
			if st == nil || st.generation != r.generation {
				if p, ok := pending[r.id]; ok {
					if p == nil {
						delete(states, r.id)
					} else {
						states[r.id] = p
					}
					delete(pending, r.id)
					updateTasks()
				}
				tryQuiesce()
				continue
			}
			if st.retired {
				// The result still completed its collection and storage attempt,
				// but its configuration is no longer active. Do not let stale
				// status or incident callbacks contaminate the replacement task.
				st.busy = false
				if p, ok := pending[r.id]; ok {
					if p == nil {
						delete(states, r.id)
					} else {
						states[r.id] = p
					}
					delete(pending, r.id)
					updateTasks()
				}
				tryQuiesce()
				continue
			}
			st.busy = false
			t := r.task
			now := clock.Now()
			s.mu.Lock()
			state := s.status[t.ID]
			state.LastRun = r.at
			state.QueueLagMS = max(int64(0), r.at.Sub(r.scheduled).Milliseconds())
			state.Running = false
			if r.err != nil {
				state.Failures++
				st.backoff = min(st.backoff*2, 15*time.Minute)
				st.next = now.Add(st.backoff)
			} else {
				st.backoff = t.Interval
				st.next = r.scheduled.Add(t.Interval)
				if !st.next.After(now) {
					missed := uint64(now.Sub(st.next)/t.Interval) + 1
					state.MissedRuns = saturatingAddUint64(state.MissedRuns, missed)
					st.next = st.next.Add(time.Duration(missed) * t.Interval)
				}
			}
			st.next = st.next.Add(durationJitter(s.Jitter))
			state.CollectorError = !r.collectionOK
			state.StorageError = r.storageError
			if r.collectionOK {
				state.LastSuccess = r.at
				state.SampleCount = r.sampleCount
			}
			s.status[t.ID] = state
			s.mu.Unlock()
			if callbacks != nil {
				callbacks <- resultCallback{task: t, at: r.at, collectionOK: r.collectionOK}
			}
			if p, ok := pending[r.id]; ok {
				if p == nil {
					delete(states, r.id)
				} else {
					states[r.id] = p
				}
				delete(pending, r.id)
				updateTasks()
			}
			tryQuiesce()
		case <-ticker.C():
			tryQuiesce()
			if paused {
				continue
			}
			now = clock.Now()
			for _, id := range order {
				st := states[id]
				if st == nil || st.retired {
					continue
				}
				if st.busy || now.Before(st.next) {
					continue
				}
				select {
				case jobs <- job{id: id, generation: st.generation, task: st.task, scheduled: st.next}:
					st.busy = true
					t := st.task
					s.mu.Lock()
					state := s.status[t.ID]
					state.Running = true
					s.status[t.ID] = state
					s.mu.Unlock()
				default:
					s.mu.Lock()
					state := s.status[st.task.ID]
					state.QueueSaturated++
					s.status[st.task.ID] = state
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

func saturatingAddUint64(current, add uint64) uint64 {
	if add > ^uint64(0)-current {
		return ^uint64(0)
	}
	return current + add
}

func validateSamples(samples []series.Sample) error {
	return series.ValidateSamples(samples)
}
