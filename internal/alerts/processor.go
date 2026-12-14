package alerts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Boym323/HomeMonitor/internal/series"
)

// ErrProcessorBusy is returned when TryReloadRules cannot acquire the
// processor lock without waiting.
var ErrProcessorBusy = errors.New("alert processor is busy")

// Processor serializes evaluations and replays its journal before accepting data.
type Processor struct {
	mu                  sync.Mutex
	rules               []Rule
	journal             Journal
	notifier            NotificationSink
	active              map[string]Incident
	pending             map[string]int
	recovering          map[string]int
	last                map[string]time.Time
	collectorFailures   map[string]int
	collectorRecoveries map[string]int
	journalFailed       atomic.Bool
	journalUncertain    bool
}

type recentJournal interface{ ReadRecent(int) ([]Event, error) }

func New(rules []Rule, journal Journal) (*Processor, error) {
	return NewWithNotificationSink(rules, journal, nil)
}

// NewWithNotificationSink adds an in-process event sink. Production startup
// uses New; tests can inject a local recorder without enabling external delivery.
func NewWithNotificationSink(rules []Rule, journal Journal, notifier NotificationSink) (*Processor, error) {
	if len(rules) > 256 {
		return nil, errors.New("too many alert rules")
	}
	seen := map[string]bool{}
	for _, r := range rules {
		if err := validateRule(r); err != nil {
			return nil, err
		}
		if seen[r.ID] {
			return nil, errors.New("duplicate alert rule")
		}
		seen[r.ID] = true
	}
	p := &Processor{rules: cloneRules(rules), journal: journal, notifier: notifier, active: map[string]Incident{}, pending: map[string]int{}, recovering: map[string]int{}, last: map[string]time.Time{}, collectorFailures: map[string]int{}, collectorRecoveries: map[string]int{}}
	if journal != nil {
		events, err := journal.Read()
		if err != nil {
			return nil, err
		}
		if len(events) > 100000 {
			return nil, errors.New("incident journal event limit exceeded")
		}
		for _, e := range events {
			if err := p.replay(e); err != nil {
				return nil, err
			}
		}
	}
	return p, nil
}

// ReloadRules swaps a validated rule set. Rules with open incidents cannot be
// removed, because their recovery policy must survive process restarts.
func (p *Processor) ReloadRules(rules []Rule) error {
	return p.reloadRules(rules, false)
}

// TryReloadRules changes rules only when the processor mutex is immediately
// available. Configuration watchers can retry contention without blocking the
// scheduler loop behind incident journal I/O.
func (p *Processor) TryReloadRules(rules []Rule) error {
	return p.reloadRules(rules, true)
}

func (p *Processor) reloadRules(rules []Rule, nonBlocking bool) error {
	if err := validateRules(rules); err != nil {
		return err
	}
	if nonBlocking {
		if !p.mu.TryLock() {
			return ErrProcessorBusy
		}
	} else {
		p.mu.Lock()
	}
	defer p.mu.Unlock()
	return p.reloadRulesLocked(rules, nil)
}

// TryReloadRulesWith runs commit while holding the processor configuration
// lock, then publishes the validated rule set. It lets the poller commit the
// inventory file and alert rules at the same scheduler boundary.
func (p *Processor) TryReloadRulesWith(rules []Rule, commit func() error) error {
	if err := validateRules(rules); err != nil {
		return err
	}
	if !p.mu.TryLock() {
		return ErrProcessorBusy
	}
	defer p.mu.Unlock()
	return p.reloadRulesLocked(rules, commit)
}

func (p *Processor) reloadRulesLocked(rules []Rule, commit func() error) error {
	oldByID := make(map[string]Rule, len(p.rules))
	newIDs := make(map[string]bool, len(rules))
	for _, r := range p.rules {
		oldByID[r.ID] = r
	}
	for _, r := range rules {
		newIDs[r.ID] = true
	}
	for _, incident := range p.active {
		if _, wasConfigured := oldByID[incident.RuleID]; wasConfigured && !newIDs[incident.RuleID] {
			return errors.New("cannot remove alert rule with an active incident")
		}
	}
	if commit != nil {
		if err := commit(); err != nil {
			return err
		}
	}
	for id := range oldByID {
		if !newIDs[id] {
			p.resetRuleCountersLocked(id)
		}
	}
	for _, r := range rules {
		if old, ok := oldByID[r.ID]; ok && !reflect.DeepEqual(old, r) {
			p.resetRuleCountersLocked(r.ID)
		}
	}
	p.rules = cloneRules(rules)
	return nil
}

func (p *Processor) resetRuleCountersLocked(ruleID string) {
	suffix := "\x00" + ruleID
	for key := range p.pending {
		if len(key) >= len(suffix) && key[len(key)-len(suffix):] == suffix {
			delete(p.pending, key)
		}
	}
	for key := range p.recovering {
		if len(key) >= len(suffix) && key[len(key)-len(suffix):] == suffix {
			delete(p.recovering, key)
		}
	}
}

func validateRules(rules []Rule) error {
	if len(rules) > 256 {
		return errors.New("too many alert rules")
	}
	seen := make(map[string]bool, len(rules))
	for _, r := range rules {
		if err := validateRule(r); err != nil {
			return err
		}
		if seen[r.ID] {
			return errors.New("duplicate alert rule")
		}
		seen[r.ID] = true
	}
	return nil
}

func cloneRules(rules []Rule) []Rule {
	cloned := append([]Rule(nil), rules...)
	for i := range cloned {
		cloned[i].Windows = append([]ServiceWindow(nil), cloned[i].Windows...)
		for j := range cloned[i].Windows {
			cloned[i].Windows[j].Weekdays = append([]time.Weekday(nil), cloned[i].Windows[j].Weekdays...)
		}
	}
	return cloned
}

func (p *Processor) replay(e Event) error {
	if e.Action != "opened" && e.Action != "resolved" {
		return errors.New("invalid journal action")
	}
	key := incidentKey(e.Incident)
	if e.Action == "opened" {
		if _, ok := p.active[key]; ok {
			return errors.New("duplicate active incident in journal")
		}
		p.active[key] = e.Incident
	} else {
		if _, ok := p.active[key]; !ok {
			return errors.New("resolution without active incident")
		}
		delete(p.active, key)
	}
	return nil
}

var collectorIDPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)

// CollectorResult records a collector outage after two consecutive failures
// and resolves it after two consecutive successful collections.
func (p *Processor) CollectorResult(device, collector string, failed bool, now time.Time) error {
	if !collectorIDPattern.MatchString(device) || !collectorIDPattern.MatchString(collector) {
		return errors.New("invalid collector health identity")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	key := device + "\x00collector\x00" + collector
	if failed {
		p.collectorFailures[key]++
		p.collectorRecoveries[key] = 0
		if p.collectorFailures[key] < 2 {
			return nil
		}
		if _, active := p.active[key]; active {
			return nil
		}
		incident := makeCollectorIncident(device, collector, now)
		persisted, err := p.append(Event{Action: "opened", At: now.UTC(), Incident: incident})
		if err != nil && !persisted {
			return err
		}
		p.active[key] = incident
		return err
	}
	p.collectorFailures[key] = 0
	incident, active := p.active[key]
	if !active {
		p.collectorRecoveries[key] = 0
		return nil
	}
	p.collectorRecoveries[key]++
	if p.collectorRecoveries[key] < 2 {
		return nil
	}
	resolved := now.UTC()
	incident.State = "resolved"
	incident.ResolvedAt = &resolved
	incident.Value = 1
	persisted, err := p.append(Event{Action: "resolved", At: resolved, Incident: incident})
	if err != nil && !persisted {
		return err
	}
	delete(p.active, key)
	delete(p.collectorRecoveries, key)
	return err
}

func incidentKey(incident Incident) string {
	if incident.Collector != "" {
		return incident.Device + "\x00collector\x00" + incident.Collector
	}
	return incident.Device + "\x00" + incident.RuleID
}

func makeCollectorIncident(device, collector string, now time.Time) Incident {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00collector\x00%s\x00%s", device, collector, now.UTC().Format(time.RFC3339Nano))))
	return Incident{ID: hex.EncodeToString(sum[:12]), RuleID: "collector-down", Collector: collector, Device: device, Metric: "homemonitor_collector_up", Unit: "state", Severity: Warning, State: "open", StartedAt: now.UTC(), Value: 0}
}

// Evaluate processes one fresh observation. A nil sample means data is absent.
func (p *Processor) Evaluate(device string, sample *series.Sample, collectorErr error, now time.Time, staleAfter time.Duration) (Evaluation, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := Evaluation{Device: Unknown, Collector: CollectorOK}
	if collectorErr != nil {
		out.Collector = CollectorFailed
	}
	if sample == nil {
		return out, nil
	}
	if len(p.rules) == 0 {
		return out, nil
	}
	if err := validateObservation(device, sample); err != nil {
		return out, err
	}
	if staleAfter <= 0 || now.Sub(sample.Time) > staleAfter || sample.Time.After(now.Add(time.Minute)) {
		return out, nil
	}
	seriesKey := device + "\x00" + sample.Metric
	if prior := p.last[seriesKey]; !prior.IsZero() && !sample.Time.After(prior) {
		return out, nil
	}
	p.last[seriesKey] = sample.Time
	matched := false
	for _, r := range p.rules {
		if r.Metric != sample.Metric || r.Unit != sample.Unit || !inWindows(r, now) {
			continue
		}
		matched = true
		key := device + "\x00" + r.ID
		incident, open := p.active[key]
		if open {
			if isRecovered(r, sample.Value) {
				p.recovering[key]++
				if p.recovering[key] >= r.RecoveryConsecutive {
					resolved := now.UTC()
					incident.State = "resolved"
					incident.ResolvedAt = &resolved
					incident.Value = sample.Value
					persisted, err := p.append(Event{Action: "resolved", At: resolved, Incident: incident})
					if err != nil && !persisted {
						return out, err
					}
					delete(p.active, key)
					delete(p.pending, key)
					delete(p.recovering, key)
					open = false
					if err != nil {
						return out, err
					}
				}
			} else {
				p.recovering[key] = 0
				incident.Value = sample.Value
				p.active[key] = incident
			}
		}
		if !open {
			if isViolation(r, sample.Value) {
				p.pending[key]++
				if p.pending[key] >= r.Consecutive {
					incident = makeIncident(r, device, sample, now)
					persisted, err := p.append(Event{Action: "opened", At: now.UTC(), Incident: incident})
					if err != nil && !persisted {
						return out, err
					}
					p.active[key] = incident
					p.pending[key] = 0
					open = true
					if err != nil {
						copy := incident
						out.Incident = &copy
						if r.Severity == Critical {
							out.Device = Unavailable
						} else if out.Device == Unknown || out.Device == Available {
							out.Device = Degraded
						}
						return out, err
					}
				}
			} else {
				p.pending[key] = 0
			}
		}
		if open {
			copy := p.active[key]
			out.Incident = &copy
			if r.Severity == Critical {
				out.Device = Unavailable
			} else if out.Device == Unknown || out.Device == Available {
				out.Device = Degraded
			}
		}
	}
	if matched && out.Device == Unknown {
		out.Device = Available
	}
	return out, nil
}

func (p *Processor) append(e Event) (bool, error) {
	if p.journal != nil {
		if p.journalUncertain {
			return false, errors.New("incident journal outcome is uncertain; restart required")
		}
		err := p.journal.Append(e)
		if err != nil {
			p.journalFailed.Store(true)
			// A failed sync can still leave a complete event at the journal tail.
			// Reconcile that one bounded record before changing in-memory state.
			if recent, ok := p.journal.(recentJournal); ok {
				events, readErr := recent.ReadRecent(1)
				if readErr == nil {
					if len(events) == 1 && reflect.DeepEqual(events[0], e) {
						return true, err
					}
					return false, err
				}
			}
			// Without a successful readback, later appends could create a second
			// transition for an event that actually committed.
			p.journalUncertain = true
			return false, err
		}
		return true, nil
	}
	if p.notifier != nil {
		p.notifier.Notify(e)
	}
	return true, nil
}

// JournalFailed reports whether an incident event could not be persisted.
func (p *Processor) JournalFailed() bool { return p.journalFailed.Load() }

func (p *Processor) Active() []Incident {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Incident, 0, len(p.active))
	for _, incident := range p.active {
		out = append(out, incident)
	}
	return out
}

func (p *Processor) History(limit int) ([]Event, error) {
	if limit < 1 || limit > 1000 {
		return nil, errors.New("history limit must be 1..1000")
	}
	if p.journal == nil {
		return []Event{}, nil
	}
	var events []Event
	var err error
	if recent, ok := p.journal.(recentJournal); ok {
		events, err = recent.ReadRecent(limit)
	} else {
		events, err = p.journal.Read()
	}
	if err != nil {
		return nil, err
	}
	if len(events) > limit {
		events = events[len(events)-limit:]
	}
	return events, nil
}
func makeIncident(r Rule, device string, s *series.Sample, now time.Time) Incident {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%s", device, r.ID, now.UTC().Format(time.RFC3339Nano))))
	return Incident{ID: hex.EncodeToString(sum[:12]), RuleID: r.ID, Device: device, Metric: r.Metric, Unit: r.Unit, Severity: r.Severity, State: "open", StartedAt: now.UTC(), Value: s.Value}
}
func inWindows(r Rule, now time.Time) bool {
	if len(r.Windows) == 0 {
		return true
	}
	for _, w := range r.Windows {
		if windowOpen(w, now) {
			return true
		}
	}
	return false
}

// Sink persists observations before evaluating configured rules. A slow
// incident journal must not delay the durable metric queue handoff.
type Sink struct {
	Next interface {
		Write(context.Context, []series.Sample) error
	}
	Processor      *Processor
	StaleAfter     time.Duration
	StaleAfterFunc func() time.Duration
}

func (s Sink) Write(ctx context.Context, samples []series.Sample) error {
	var storageErr error
	if s.Next == nil {
		storageErr = errors.New("metric sink unavailable")
	} else {
		storageErr = s.Next.Write(ctx, samples)
	}
	if s.Processor != nil {
		now := time.Now()
		staleAfter := s.StaleAfter
		if s.StaleAfterFunc != nil {
			staleAfter = s.StaleAfterFunc()
		}
		for i := range samples {
			device := samples[i].Labels["device"]
			if device == "" {
				continue
			}
			_, _ = s.Processor.Evaluate(device, &samples[i], nil, now, staleAfter)
		}
	}
	return storageErr
}
