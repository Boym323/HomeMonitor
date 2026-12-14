package alerts

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Boym323/HomeMonitor/internal/series"
)

func sample(at time.Time, value float64) *series.Sample {
	return &series.Sample{Metric: "temperature_celsius", Unit: "C", Kind: series.Gauge, Labels: map[string]string{"device": "boiler"}, Time: at, Value: value}
}
func TestThresholdDedupRecoveryAndRestart(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	j, err := NewFileJournal(filepath.Join(t.TempDir(), "incidents.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	r := Rule{ID: "hot", Metric: "temperature_celsius", Unit: "C", Direction: Above, Threshold: 70, Hysteresis: 5, Severity: Critical, Consecutive: 2, RecoveryConsecutive: 2}
	p, err := New([]Rule{r}, j)
	if err != nil {
		t.Fatal(err)
	}
	e, err := p.Evaluate("boiler", sample(now, 75), nil, now, time.Minute)
	if err != nil || e.Incident != nil {
		t.Fatalf("opened too early: %+v %v", e, err)
	}
	e, err = p.Evaluate("boiler", sample(now.Add(time.Second), 76), nil, now.Add(time.Second), time.Minute)
	if err != nil || e.Incident == nil || e.Device != Unavailable {
		t.Fatalf("did not open critical incident: %+v %v", e, err)
	}
	p, err = New([]Rule{r}, j)
	if err != nil {
		t.Fatal(err)
	}
	e, err = p.Evaluate("boiler", sample(now.Add(2*time.Second), 64), nil, now.Add(2*time.Second), time.Minute)
	if err != nil || e.Incident == nil {
		t.Fatalf("resolved before recovery count: %+v %v", e, err)
	}
	e, err = p.Evaluate("boiler", sample(now.Add(3*time.Second), 64), nil, now.Add(3*time.Second), time.Minute)
	if err != nil || e.Incident != nil || e.Device != Available {
		t.Fatalf("did not recover: %+v %v", e, err)
	}
	events, err := j.Read()
	if err != nil || len(events) != 2 || events[0].Action != "opened" || events[1].Action != "resolved" {
		t.Fatalf("journal events: %+v %v", events, err)
	}
}

func TestReloadRulesRejectsRemovingRuleWithActiveIncident(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	rule := Rule{ID: "hot", Metric: "temperature_celsius", Unit: "C", Direction: Above, Threshold: 70, Hysteresis: 5, Severity: Warning, Consecutive: 1, RecoveryConsecutive: 1}
	p, err := New([]Rule{rule}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = p.Evaluate("boiler", sample(now, 80), nil, now, time.Minute); err != nil {
		t.Fatal(err)
	}
	if len(p.Active()) != 1 {
		t.Fatal("expected an active incident before reload")
	}
	if err = p.ReloadRules(nil); err == nil {
		t.Fatal("removed a rule whose incident is still active")
	}
	if _, err = p.Evaluate("boiler", sample(now.Add(time.Second), 60), nil, now.Add(time.Second), time.Minute); err != nil {
		t.Fatal(err)
	}
	if len(p.Active()) != 0 {
		t.Fatalf("incident did not recover under its configured rule: %+v", p.Active())
	}
	if err = p.ReloadRules(nil); err != nil {
		t.Fatalf("could not remove rule after recovery: %v", err)
	}
}

func TestReloadRulesRejectsInvalidSetWithoutChangingCurrentRules(t *testing.T) {
	rule := Rule{ID: "hot", Metric: "temperature_celsius", Unit: "C", Direction: Above, Threshold: 70, Severity: Warning, Consecutive: 1, RecoveryConsecutive: 1}
	p, err := New([]Rule{rule}, nil)
	if err != nil {
		t.Fatal(err)
	}
	invalid := rule
	invalid.ID = "bad id"
	if err = p.ReloadRules([]Rule{invalid}); err == nil {
		t.Fatal("accepted invalid rule set")
	}
	if _, err = p.Evaluate("boiler", sample(time.Now(), 80), nil, time.Now(), time.Minute); err != nil {
		t.Fatal(err)
	}
	if len(p.Active()) != 1 {
		t.Fatal("invalid reload changed the active rule set")
	}
}

func TestTryReloadRulesReturnsWhenProcessorIsBusy(t *testing.T) {
	p, err := New(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	err = p.TryReloadRules(nil)
	p.mu.Unlock()
	if !errors.Is(err, ErrProcessorBusy) {
		t.Fatalf("busy processor reload error=%v, want %v", err, ErrProcessorBusy)
	}
	if err := p.TryReloadRules(nil); err != nil {
		t.Fatalf("reload did not succeed after processor became available: %v", err)
	}
}

func TestTryReloadRulesWithKeepsOldRulesWhenCommitFails(t *testing.T) {
	rule := Rule{ID: "hot", Metric: "temperature_celsius", Unit: "C", Direction: Above, Threshold: 70, Severity: Warning, Consecutive: 1, RecoveryConsecutive: 1}
	p, err := New([]Rule{rule}, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitErr := errors.New("synthetic atomic file failure")
	if err := p.TryReloadRulesWith(nil, func() error { return commitErr }); !errors.Is(err, commitErr) {
		t.Fatalf("commit error=%v want %v", err, commitErr)
	}
	now := time.Now()
	if _, err := p.Evaluate("boiler", sample(now, 80), nil, now, time.Minute); err != nil {
		t.Fatal(err)
	}
	if len(p.Active()) != 1 {
		t.Fatal("failed commit changed the active alert rules")
	}
}

type failingJournal struct{}

func (failingJournal) Read() ([]Event, error) { return nil, nil }
func (failingJournal) Append(Event) error     { return errors.New("synthetic journal failure") }

type recordingMetrics struct{ calls int }

func (r *recordingMetrics) Write(_ context.Context, samples []series.Sample) error {
	r.calls++
	return nil
}

type blockingJournal struct {
	started chan struct{}
	release chan struct{}
}

func (j blockingJournal) Read() ([]Event, error) { return nil, nil }
func (j blockingJournal) Append(Event) error {
	close(j.started)
	<-j.release
	return nil
}

type notifyingMetrics struct{ wrote chan struct{} }

func (m notifyingMetrics) Write(context.Context, []series.Sample) error {
	close(m.wrote)
	return nil
}

type failedMetrics struct{ err error }

func (m failedMetrics) Write(context.Context, []series.Sample) error { return m.err }

type uncertainAppendJournal struct {
	events         []Event
	failNext       bool
	failReadRecent bool
}

func (j *uncertainAppendJournal) Read() ([]Event, error) {
	return append([]Event(nil), j.events...), nil
}
func (j *uncertainAppendJournal) ReadRecent(limit int) ([]Event, error) {
	if j.failReadRecent {
		return nil, errors.New("synthetic readback failure")
	}
	if limit < 1 {
		return nil, errors.New("invalid limit")
	}
	start := max(0, len(j.events)-limit)
	return append([]Event(nil), j.events[start:]...), nil
}
func (j *uncertainAppendJournal) Append(event Event) error {
	j.events = append(j.events, event)
	if j.failNext {
		j.failNext = false
		return errors.New("synthetic fsync failure after complete append")
	}
	return nil
}

type recordingNotifications struct{ events []Event }

func (r *recordingNotifications) Notify(event Event) { r.events = append(r.events, event) }

func TestInProcessNotificationSinkReceivesOnlyIncidentTransitions(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	notifications := &recordingNotifications{}
	rule := Rule{ID: "hot", Metric: "temperature_celsius", Unit: "C", Direction: Above, Threshold: 70, Hysteresis: 5, Severity: Warning, Consecutive: 2, RecoveryConsecutive: 2}
	p, err := NewWithNotificationSink([]Rule{rule}, nil, notifications)
	if err != nil {
		t.Fatal(err)
	}
	for i, value := range []float64{75, 76, 80, 64, 63} {
		at := now.Add(time.Duration(i) * time.Second)
		if _, err := p.Evaluate("boiler", sample(at, value), nil, at, time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	if len(notifications.events) != 2 || notifications.events[0].Action != "opened" || notifications.events[1].Action != "resolved" {
		t.Fatalf("notification sink saw unexpected events: %+v", notifications.events)
	}
}

func TestJournalFailureDoesNotDropMetricBatch(t *testing.T) {
	rule := Rule{ID: "hot", Metric: "temperature_celsius", Unit: "C", Direction: Above, Threshold: 70, Severity: Warning, Consecutive: 1, RecoveryConsecutive: 1}
	p, err := New([]Rule{rule}, failingJournal{})
	if err != nil {
		t.Fatal(err)
	}
	storage := &recordingMetrics{}
	sink := Sink{Next: storage, Processor: p, StaleAfter: time.Minute}
	sample := *sample(time.Now(), 80)
	err = sink.Write(context.Background(), []series.Sample{sample})
	if err != nil {
		t.Fatalf("incident journal failure escaped metric write: %v", err)
	}
	if storage.calls != 1 {
		t.Fatalf("metric batch was dropped: storage calls=%d", storage.calls)
	}
	if !p.JournalFailed() {
		t.Fatal("journal failure was not exposed")
	}
}

func TestFullIncidentJournalDoesNotDropMetricBatchAndReplaysActiveIncident(t *testing.T) {
	rule := Rule{ID: "hot", Metric: "temperature_celsius", Unit: "C", Direction: Above, Threshold: 70, Severity: Warning, Consecutive: 1, RecoveryConsecutive: 1}
	path := filepath.Join(t.TempDir(), "incidents.jsonl")
	journal, err := NewFileJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	preview := Event{Action: "opened", At: now, Incident: makeIncident(rule, "device-a", sample(now, 80), now)}
	line, err := json.Marshal(preview)
	if err != nil {
		t.Fatal(err)
	}
	lineBytes := int64(len(line) + 1)
	// Leave room for timestamp-length variation in one real event while keeping
	// the capacity well below the minimum needed for two active events.
	journal.maxBytes = lineBytes + lineBytes/2
	p, err := New([]Rule{rule}, journal)
	if err != nil {
		t.Fatal(err)
	}
	storage := &recordingMetrics{}
	sink := Sink{Next: storage, Processor: p, StaleAfter: time.Minute}
	a := *sample(now, 80)
	a.Labels["device"] = "device-a"
	b := *sample(now, 82)
	b.Labels["device"] = "device-b"
	if err := sink.Write(context.Background(), []series.Sample{a, b}); err != nil {
		t.Fatalf("journal capacity failure escaped metric write: %v", err)
	}
	if storage.calls != 1 {
		t.Fatalf("full incident journal dropped metric batch: storage calls=%d", storage.calls)
	}
	if !p.JournalFailed() {
		t.Fatal("full incident journal failure was not exposed")
	}
	active := p.Active()
	if len(active) != 1 || active[0].Device != "device-a" {
		t.Fatalf("active incidents changed after capacity failure: %+v", active)
	}
	replayed, err := New([]Rule{rule}, journal)
	if err != nil || len(replayed.Active()) != 1 || replayed.Active()[0].Device != "device-a" {
		t.Fatalf("active incident did not survive replay after capacity failure: active=%+v err=%v", replayed.Active(), err)
	}
}

func TestMetricBatchIsPersistedBeforeIncidentJournalAppend(t *testing.T) {
	rule := Rule{ID: "hot", Metric: "temperature_celsius", Unit: "C", Direction: Above, Threshold: 70, Severity: Warning, Consecutive: 1, RecoveryConsecutive: 1}
	journal := blockingJournal{started: make(chan struct{}), release: make(chan struct{})}
	p, err := New([]Rule{rule}, journal)
	if err != nil {
		t.Fatal(err)
	}
	storage := notifyingMetrics{wrote: make(chan struct{})}
	sink := Sink{Next: storage, Processor: p, StaleAfter: time.Minute}
	done := make(chan error, 1)
	go func() { done <- sink.Write(context.Background(), []series.Sample{*sample(time.Now(), 80)}) }()
	select {
	case <-storage.wrote:
	case <-time.After(100 * time.Millisecond):
		close(journal.release)
		<-done
		t.Fatal("metric batch waited for the incident journal append")
	}
	select {
	case <-journal.started:
	case <-time.After(time.Second):
		close(journal.release)
		t.Fatal("incident evaluation did not append its transition")
	}
	close(journal.release)
	if err := <-done; err != nil {
		t.Fatalf("sink write failed: %v", err)
	}
}

func TestIncidentEvaluationContinuesWhenMetricPersistenceFails(t *testing.T) {
	rule := Rule{ID: "hot", Metric: "temperature_celsius", Unit: "C", Direction: Above, Threshold: 70, Severity: Warning, Consecutive: 1, RecoveryConsecutive: 1}
	p, err := New([]Rule{rule}, failingJournal{})
	if err != nil {
		t.Fatal(err)
	}
	wantErr := errors.New("synthetic metric storage failure")
	sink := Sink{Next: failedMetrics{err: wantErr}, Processor: p, StaleAfter: time.Minute}
	err = sink.Write(context.Background(), []series.Sample{*sample(time.Now(), 80)})
	if !errors.Is(err, wantErr) {
		t.Fatalf("sink error=%v, want %v", err, wantErr)
	}
	if !p.JournalFailed() {
		t.Fatal("incident evaluation did not attempt journal persistence after metric failure")
	}
}

func TestUncertainJournalAppendDoesNotDuplicateIncidentOnReplay(t *testing.T) {
	rule := Rule{ID: "hot", Metric: "temperature_celsius", Unit: "C", Direction: Above, Threshold: 70, Severity: Warning, Consecutive: 1, RecoveryConsecutive: 1}
	path := filepath.Join(t.TempDir(), "incidents.jsonl")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	journal, err := NewFileJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	failNextSync := true
	journal.syncFile = func(file *os.File) error {
		if failNextSync {
			failNextSync = false
			return errors.New("synthetic fsync failure after complete append")
		}
		return file.Sync()
	}
	p, err := New([]Rule{rule}, journal)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if _, err := p.Evaluate("boiler", sample(now, 80), nil, now, time.Minute); err == nil {
		t.Fatal("uncertain append failure was not reported")
	}
	if !p.JournalFailed() {
		t.Fatal("uncertain append failure was not exposed")
	}
	if _, err := p.Evaluate("boiler", sample(now.Add(time.Second), 82), nil, now.Add(time.Second), time.Minute); err != nil {
		t.Fatalf("subsequent sample failed: %v", err)
	}
	replayed, err := New([]Rule{rule}, journal)
	if err != nil {
		t.Fatalf("journal could not replay after uncertain append: %v", err)
	}
	active := replayed.Active()
	if len(active) != 1 || active[0].Device != "boiler" || active[0].Value != 80 {
		t.Fatalf("unexpected replayed incident after uncertain append: %+v", active)
	}
	failNextSync = true
	resolvedAt := now.Add(2 * time.Second)
	if _, err := replayed.Evaluate("boiler", sample(resolvedAt, 60), nil, resolvedAt, time.Minute); err == nil {
		t.Fatal("uncertain resolution append failure was not reported")
	}
	if len(replayed.Active()) != 0 {
		t.Fatalf("committed resolution remained active in memory: %+v", replayed.Active())
	}
	afterResolution, err := New([]Rule{rule}, journal)
	if err != nil {
		t.Fatalf("journal could not replay after uncertain resolution: %v", err)
	}
	if len(afterResolution.Active()) != 0 {
		t.Fatalf("resolved incident became active again after replay: %+v", afterResolution.Active())
	}
	events, err := journal.Read()
	if err != nil || len(events) != 2 {
		t.Fatalf("uncertain append was duplicated or unreadable: events=%+v err=%v", events, err)
	}
}

func TestUnresolvedJournalAppendOutcomeStopsFurtherAppends(t *testing.T) {
	rule := Rule{ID: "hot", Metric: "temperature_celsius", Unit: "C", Direction: Above, Threshold: 70, Severity: Warning, Consecutive: 1, RecoveryConsecutive: 1}
	journal := &uncertainAppendJournal{failNext: true, failReadRecent: true}
	p, err := New([]Rule{rule}, journal)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if _, err := p.Evaluate("boiler", sample(now, 80), nil, now, time.Minute); err == nil {
		t.Fatal("uncertain append failure was not reported")
	}
	journal.failReadRecent = false
	if _, err := p.Evaluate("boiler", sample(now.Add(time.Second), 82), nil, now.Add(time.Second), time.Minute); err == nil {
		t.Fatal("processor accepted another journal append before resolving prior outcome")
	}
	if len(journal.events) != 1 {
		t.Fatalf("uncertain open was duplicated after readback failed: %+v", journal.events)
	}
	replayed, err := New([]Rule{rule}, journal)
	if err != nil || len(replayed.Active()) != 1 {
		t.Fatalf("journal failed to replay its single committed open: active=%+v err=%v", replayed.Active(), err)
	}
}

func TestUncertainCollectorIncidentTransitionsReplay(t *testing.T) {
	journal := &uncertainAppendJournal{failNext: true}
	p, err := New(nil, journal)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := p.CollectorResult("boiler", "http-poll", true, now); err != nil {
		t.Fatalf("first failure should not yet open an incident: %v", err)
	}
	if err := p.CollectorResult("boiler", "http-poll", true, now.Add(time.Second)); err == nil {
		t.Fatal("uncertain collector-open append failure was not reported")
	}
	if len(p.Active()) != 1 {
		t.Fatalf("committed collector incident is not active: %+v", p.Active())
	}
	if err := p.CollectorResult("boiler", "http-poll", true, now.Add(2*time.Second)); err != nil {
		t.Fatalf("active collector incident generated another append: %v", err)
	}
	journal.failNext = true
	if err := p.CollectorResult("boiler", "http-poll", false, now.Add(3*time.Second)); err != nil {
		t.Fatalf("first recovery should not yet resolve an incident: %v", err)
	}
	if err := p.CollectorResult("boiler", "http-poll", false, now.Add(4*time.Second)); err == nil {
		t.Fatal("uncertain collector-resolution append failure was not reported")
	}
	if len(p.Active()) != 0 {
		t.Fatalf("committed collector resolution is still active: %+v", p.Active())
	}
	replayed, err := New(nil, journal)
	if err != nil || len(replayed.Active()) != 0 {
		t.Fatalf("collector incident transitions did not replay: active=%+v err=%v", replayed.Active(), err)
	}
	if len(journal.events) != 2 {
		t.Fatalf("unexpected collector journal events: %+v", journal.events)
	}
}

func TestJournalCompactsAtLimitAndReplaysActiveIncident(t *testing.T) {
	j := &FileJournal{path: filepath.Join(t.TempDir(), "incidents.jsonl"), maxBytes: 700}
	incident := Incident{ID: "a", RuleID: "hot", Device: "boiler", Metric: "temperature_celsius", Unit: "C", Severity: Warning, State: "open", StartedAt: time.Now(), Value: 80}
	if err := j.Append(Event{Action: "opened", At: time.Now(), Incident: incident}); err != nil {
		t.Fatal(err)
	}
	resolved := incident
	resolved.State = "resolved"
	at := time.Now()
	resolved.ResolvedAt = &at
	if err := j.Append(Event{Action: "resolved", At: at, Incident: resolved}); err != nil {
		t.Fatal(err)
	}
	incident.ID = "b"
	incident.StartedAt = time.Now()
	if err := j.Append(Event{Action: "opened", At: incident.StartedAt, Incident: incident}); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(j.path)
	if err != nil || info.Size() > j.maxBytes {
		t.Fatalf("journal exceeds configured limit: info=%v err=%v", info, err)
	}
	p, err := New(nil, j)
	if err != nil {
		t.Fatal(err)
	}
	active := p.Active()
	if len(active) != 1 || active[0].ID != "b" {
		t.Fatalf("active incidents did not replay after compaction: %+v", active)
	}
}

func TestJournalReadRecentKeepsOnlyNewestEvents(t *testing.T) {
	j, err := NewFileJournal(filepath.Join(t.TempDir(), "incidents.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		incident := Incident{ID: fmt.Sprint(i), State: "open"}
		if err := j.Append(Event{Action: "opened", At: time.Unix(int64(i), 0), Incident: incident}); err != nil {
			t.Fatal(err)
		}
	}
	events, err := j.ReadRecent(2)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[0].Incident.ID != "3" || events[1].Incident.ID != "4" {
		t.Fatalf("unexpected recent journal events: %+v", events)
	}
}

func TestFlappingDoesNotOpenOrDuplicateIncidents(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	j, err := NewFileJournal(filepath.Join(t.TempDir(), "incidents.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	r := Rule{ID: "hot", Metric: "temperature_celsius", Unit: "C", Direction: Above, Threshold: 70, Hysteresis: 5, Severity: Warning, Consecutive: 2, RecoveryConsecutive: 2}
	p, err := New([]Rule{r}, j)
	if err != nil {
		t.Fatal(err)
	}
	values := []float64{72, 69, 73, 72, 67, 68, 75, 76, 72, 71}
	for i, value := range values {
		if _, err := p.Evaluate("boiler", sample(now.Add(time.Duration(i)*time.Second), value), nil, now.Add(time.Duration(i)*time.Second), time.Minute); err != nil {
			t.Fatal(err)
		}
	}
	events, err := j.Read()
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Action != "opened" || len(p.Active()) != 1 {
		t.Fatalf("flapping created duplicate or resolved incident: events=%+v active=%+v", events, p.Active())
	}
}

func TestCollectorOutageIncidentDeduplicatesRecoversAndReplays(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	j, err := NewFileJournal(filepath.Join(t.TempDir(), "incidents.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	p, err := New(nil, j)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.CollectorResult("router", "snmp", true, now); err != nil || len(p.Active()) != 0 {
		t.Fatalf("collector incident opened before failure threshold: %+v %v", p.Active(), err)
	}
	if err := p.CollectorResult("router", "snmp", true, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := p.CollectorResult("router", "snmp", true, now.Add(2*time.Second)); err != nil || len(p.Active()) != 1 {
		t.Fatalf("collector incident did not deduplicate: %+v %v", p.Active(), err)
	}
	p, err = New(nil, j)
	if err != nil || len(p.Active()) != 1 {
		t.Fatalf("collector incident did not replay: %+v %v", p.Active(), err)
	}
	if err := p.CollectorResult("router", "snmp", false, now.Add(3*time.Second)); err != nil || len(p.Active()) != 1 {
		t.Fatalf("collector incident resolved before recovery threshold: %+v %v", p.Active(), err)
	}
	if err := p.CollectorResult("router", "snmp", false, now.Add(4*time.Second)); err != nil || len(p.Active()) != 0 {
		t.Fatalf("collector incident did not resolve: %+v %v", p.Active(), err)
	}
	events, err := j.Read()
	if err != nil || len(events) != 2 || events[0].Action != "opened" || events[1].Action != "resolved" || events[0].Incident.Collector != "snmp" {
		t.Fatalf("unexpected collector history: %+v %v", events, err)
	}
}

func TestMissingStaleCollectorFailureAndWindows(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	r := Rule{ID: "hot", Metric: "temperature_celsius", Unit: "C", Direction: Above, Threshold: 70, Severity: Warning, Consecutive: 1, RecoveryConsecutive: 1, Windows: []ServiceWindow{{Weekdays: []time.Weekday{time.Thursday}, StartMinute: 11 * 60, EndMinute: 13 * 60}}}
	p, _ := New([]Rule{r}, nil)
	e, err := p.Evaluate("boiler", nil, errors.New("collector timeout"), now, time.Minute)
	if err != nil || e.Device != Unknown || e.Collector != CollectorFailed {
		t.Fatalf("missing sample fabricated state: %+v %v", e, err)
	}
	e, err = p.Evaluate("boiler", sample(now.Add(-2*time.Minute), 80), nil, now, time.Minute)
	if err != nil || e.Device != Unknown || e.Incident != nil {
		t.Fatalf("stale sample used: %+v %v", e, err)
	}
	e, err = p.Evaluate("boiler", sample(now, 80), nil, now, time.Minute)
	if err != nil || e.Device != Degraded || e.Incident == nil {
		t.Fatalf("weekday service window failed: %+v %v", e, err)
	}
}

func TestWindowOvernight(t *testing.T) {
	w := ServiceWindow{Weekdays: []time.Weekday{time.Monday}, StartMinute: 22 * 60, EndMinute: 2 * 60, TimeZone: "UTC"}
	if !windowOpen(w, time.Date(2026, 12, 8, 1, 0, 0, 0, time.UTC)) {
		t.Fatal("Monday overnight window should include early Tuesday")
	}
}
