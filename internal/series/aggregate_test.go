package series

import (
	"math"
	"testing"
	"time"
)

func TestAggregatePreservesGapsAndExtrema(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	b, err := Aggregate([]Sample{{Time: base.Add(2 * time.Minute), Value: 9}, {Time: base, Value: 1}, {Time: base.Add(time.Minute), Value: 3}, {Time: base.Add(5 * time.Minute), Value: 7}}, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != 2 || b[0].Min != 1 || b[0].Max != 9 || b[0].Avg() != 13.0/3 || b[0].Count != 3 || !b[1].Start.Equal(base.Add(5*time.Minute)) {
		t.Fatalf("unexpected buckets: %+v", b)
	}
}

func TestRollupWeightsByCountAndKeepsMissingIntervals(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	children := []Bucket{
		{Start: start, End: start.Add(time.Minute), Min: 0, Max: 6, Sum: 12, Count: 4},
		{Start: start.Add(time.Minute), End: start.Add(2 * time.Minute), Min: 10, Max: 10, Sum: 10, Count: 1},
		{Start: start.Add(10 * time.Minute), End: start.Add(11 * time.Minute), Min: 4, Max: 4, Sum: 4, Count: 1},
	}
	b, err := Rollup(children, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != 2 || b[0].Count != 5 || b[0].Avg() != 22.0/5 || b[0].Min != 0 || b[0].Max != 10 {
		t.Fatalf("unexpected rollup: %+v", b)
	}
}

func TestAggregateRejectsInvalidInput(t *testing.T) {
	if _, err := Aggregate(nil, 0); err == nil {
		t.Fatal("expected invalid width error")
	}
	if _, err := Aggregate([]Sample{{Time: time.Now(), Value: math.NaN()}}, time.Minute); err == nil {
		t.Fatal("expected non-finite value error")
	}
}

func TestMetricContractRejectsInvalidSeriesAndMixedAggregation(t *testing.T) {
	valid := Sample{Metric: "temperature_celsius", Unit: "celsius", Kind: Gauge, Labels: map[string]string{"device": "synthetic"}, Time: time.Now(), Value: 20}
	if err := ValidateSamples([]Sample{valid}); err != nil {
		t.Fatal(err)
	}
	invalid := valid
	invalid.Kind = "unknown"
	if err := ValidateSamples([]Sample{invalid}); err == nil {
		t.Fatal("expected kind validation error")
	}
	other := valid
	other.Metric = "humidity_percent"
	if _, err := Aggregate([]Sample{valid, other}, time.Minute); err == nil {
		t.Fatal("expected mixed-series aggregation error")
	}
}
