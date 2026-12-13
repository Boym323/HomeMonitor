package benchmarkfixture

import (
	"encoding/json"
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
