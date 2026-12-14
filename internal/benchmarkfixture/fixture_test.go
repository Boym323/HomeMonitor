package benchmarkfixture

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Boym323/HomeMonitor/internal/series"
)

func TestSamplesAndPrometheusShareActualTimestampedValues(t *testing.T) {
	at := time.Date(2026, 12, 13, 8, 0, 3, 0, time.UTC)
	p := Profile{Devices: 2, Gauges: 2, Counters: 2, Interval: time.Minute}
	samples := Samples(at, 0, p)
	if len(samples) != 4 {
		t.Fatalf("got %d samples, want 4", len(samples))
	}
	for _, sample := range samples {
		if !sample.Time.Equal(at) {
			t.Fatalf("sample timestamp %s does not preserve actual collection time %s", sample.Time, at)
		}
		if sample.Labels["device"] != "synthetic-01" || sample.Labels["collector"] != "http_json" {
			t.Fatalf("unexpected identity labels: %#v", sample.Labels)
		}
	}
	text := Prometheus(at, p)
	if got := strings.Count(text, "\n"); got != p.Devices*(p.Gauges+p.Counters) {
		t.Fatalf("got %d exposition samples, want %d", got, p.Devices*(p.Gauges+p.Counters))
	}
	if !strings.Contains(text, `homemonitor_kind="counter"`) || !strings.Contains(text, " 1797148803000\n") {
		t.Fatalf("exposition omitted kind or exact millisecond timestamp")
	}
}

func TestPrometheusBurstUsesDistinctActualTimestamps(t *testing.T) {
	at := time.Date(2026, 12, 13, 8, 0, 3, 0, time.UTC)
	p := Profile{Devices: 1, Gauges: 1, Counters: 1, Interval: time.Second}
	text := PrometheusBurst(at, p, 4, time.Second)
	lines := strings.Split(strings.TrimSpace(text), "\n")
	if len(lines) != 8 {
		t.Fatalf("got %d burst samples, want 8", len(lines))
	}
	seen := make(map[string]bool)
	gaugeValues := make(map[string]bool)
	for _, line := range lines[:4] {
		parts := strings.Fields(line)
		if len(parts) != 3 || seen[parts[2]] {
			t.Fatalf("burst sample timestamp missing or duplicated: %q", line)
		}
		seen[parts[2]] = true
		gaugeValues[parts[1]] = true
	}
	if len(gaugeValues) != 4 {
		t.Fatalf("capacity burst values should not gain repeat-value compression: got %d distinct values", len(gaugeValues))
	}
	previous := 0.0
	for i, line := range lines[4:] {
		parts := strings.Fields(line)
		if len(parts) != 3 {
			t.Fatalf("invalid counter burst sample %q", line)
		}
		value, err := strconv.ParseFloat(parts[1], 64)
		if err != nil {
			t.Fatal(err)
		}
		if i > 0 && value <= previous {
			t.Fatalf("capacity burst counter is not increasing: previous=%g current=%g", previous, value)
		}
		previous = value
	}
	if got := lines[3]; !strings.HasSuffix(got, " "+strconv.FormatInt(at.UnixMilli(), 10)) {
		t.Fatalf("last burst timestamp %q does not match actual scrape time", got)
	}
}

func TestValuesUseRealUTCMinuteWithoutForcingTimestamp(t *testing.T) {
	a := time.Date(2026, 12, 13, 8, 1, 2, 0, time.UTC)
	b := a.Add(10 * time.Second)
	c := a.Add(time.Minute)
	if Value(series.Gauge, 2, 3, a) != Value(series.Gauge, 2, 3, b) {
		t.Fatal("gauge value should be stable within a real minute slot")
	}
	if Value(series.Counter, 2, 3, c) <= Value(series.Counter, 2, 3, a) {
		t.Fatal("counter should increase in the next real minute slot")
	}
	if a.Equal(b) {
		t.Fatal("fixture must not synthesize matching timestamps")
	}
}

func TestJSONHonorsHTTPCollector128MappingLimit(t *testing.T) {
	at := time.Date(2026, 12, 13, 8, 0, 0, 0, time.UTC)
	data, err := JSON(at, 0, 64, 64)
	if err != nil {
		t.Fatal(err)
	}
	var decoded JSONDocument
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.Data) != 128 || decoded.Meta.TimestampMS != at.UnixMilli() {
		t.Fatalf("unexpected JSON fixture mapping count or timestamp: %#v", decoded)
	}
	if _, err := JSON(at, 0, 65, 64); err == nil {
		t.Fatal("expected rejection above the 128 mapping limit")
	}
}
