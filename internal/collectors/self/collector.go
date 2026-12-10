// Package self exports low-cost HomeMonitor process metrics.
package self

import (
	"context"
	"runtime"
	"time"

	"github.com/Boym323/HomeMonitor/internal/series"
)

type Collector struct {
	started time.Time
	now     func() time.Time
}

func New() *Collector { return &Collector{started: time.Now(), now: time.Now} }

func (c *Collector) Collect(ctx context.Context, target string) ([]series.Sample, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := time.Now()
	if c.now != nil {
		now = c.now()
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	labels := map[string]string{"device": target, "collector": "self"}
	observations := []struct {
		name, unit string
		kind       series.Kind
		value      float64
	}{
		{"homemonitor_go_goroutines", "goroutines", series.Gauge, float64(runtime.NumGoroutine())},
		{"homemonitor_memory_alloc_bytes", "bytes", series.Gauge, float64(mem.Alloc)},
		{"homemonitor_heap_objects", "objects", series.Gauge, float64(mem.HeapObjects)},
		{"homemonitor_gc_cycles_total", "cycles", series.Counter, float64(mem.NumGC)},
		{"homemonitor_process_uptime_seconds", "seconds", series.Gauge, now.Sub(c.started).Seconds()},
	}
	samples := make([]series.Sample, 0, len(observations))
	for _, o := range observations {
		samples = append(samples, series.Sample{Metric: o.name, Unit: o.unit, Kind: o.kind, Labels: labels, Time: now.UTC(), Value: o.value})
	}
	if err := series.ValidateSamples(samples); err != nil {
		return nil, err
	}
	return samples, nil
}
