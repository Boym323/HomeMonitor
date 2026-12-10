package self

import (
	"context"
	"testing"
	"time"
)

func TestCollectReturnsBoundedProcessMetrics(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	c := &Collector{started: start, now: func() time.Time { return start.Add(5 * time.Second) }}
	samples, err := c.Collect(context.Background(), "home-monitor")
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 5 {
		t.Fatalf("expected 5 process metrics, got %d", len(samples))
	}
	if samples[0].Labels["device"] != "home-monitor" || samples[0].Time.Location() != time.UTC {
		t.Fatalf("unexpected identity or timestamp: %+v", samples[0])
	}
	if samples[4].Value != 5 {
		t.Fatalf("unexpected uptime: %v", samples[4].Value)
	}
}

func TestCollectHonorsCancellation(t *testing.T) {
	c := New()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Collect(ctx, "home-monitor"); err == nil {
		t.Fatal("expected canceled collection")
	}
}
