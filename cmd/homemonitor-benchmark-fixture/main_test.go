package main

import (
	"context"
	"testing"
	"time"

	"github.com/Boym323/HomeMonitor/internal/benchmarkfixture"
)

func TestQueueCollectorTracksRepeatedActualSamples(t *testing.T) {
	profile := benchmarkfixture.Profile{Devices: 1, Gauges: 2, Counters: 1, Interval: time.Second}
	collector := &queueCollector{
		profile: profile,
		first:   make(map[string]time.Time),
		last:    make(map[string]time.Time),
		calls:   make(map[string]uint64),
	}
	first, err := collector.Collect(context.Background(), "synthetic-01")
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Millisecond)
	second, err := collector.Collect(context.Background(), "synthetic-01")
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != 3 || len(second) != 3 || !second[0].Time.After(first[0].Time) {
		t.Fatalf("repeated samples do not preserve separate actual collection times: first=%v second=%v", first, second)
	}
	if collector.calls["synthetic-01"] != 2 || collector.samples != 6 {
		t.Fatalf("unexpected collection totals: calls=%d samples=%d", collector.calls["synthetic-01"], collector.samples)
	}
	if !collector.first["synthetic-01"].Equal(first[0].Time) || !collector.last["synthetic-01"].Equal(second[0].Time) {
		t.Fatal("first and last collection timestamps were not retained")
	}
}

func TestSumCalls(t *testing.T) {
	if got := sumCalls(map[string]uint64{"a": 2, "b": 3}); got != 5 {
		t.Fatalf("sumCalls() = %d, want 5", got)
	}
}
