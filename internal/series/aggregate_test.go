package series

import (
	"fmt"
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

func TestAggregateCountsDuplicateTimestampsAsDistinctSamples(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	buckets, err := Aggregate([]Sample{
		{Metric: "temperature_celsius", Unit: "celsius", Kind: Gauge, Labels: map[string]string{"device": "synthetic"}, Time: base, Value: 12},
		{Metric: "temperature_celsius", Unit: "celsius", Kind: Gauge, Labels: map[string]string{"device": "synthetic"}, Time: base, Value: 18},
	}, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(buckets) != 1 || buckets[0].Count != 2 || buckets[0].Sum != 30 || buckets[0].Min != 12 || buckets[0].Max != 18 || buckets[0].Avg() != 15 {
		t.Fatalf("duplicate timestamps must remain distinct observations: %+v", buckets)
	}
}

func TestAggregateAlignsPreEpochSamplesDownward(t *testing.T) {
	sampleTime := time.Date(1969, 12, 31, 23, 59, 59, 0, time.UTC)
	buckets, err := Aggregate([]Sample{{Time: sampleTime, Value: 7}}, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	wantStart := time.Date(1969, 12, 31, 23, 55, 0, 0, time.UTC)
	if len(buckets) != 1 || !buckets[0].Start.Equal(wantStart) || !sampleTime.Before(buckets[0].End) {
		t.Fatalf("pre-epoch sample was not placed in its containing bucket: %+v", buckets)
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

func TestRollupAlignsPreEpochBucketsDownward(t *testing.T) {
	start := time.Date(1969, 12, 31, 23, 59, 0, 0, time.UTC)
	buckets, err := Rollup([]Bucket{{Start: start, End: start.Add(time.Minute), Min: 1, Max: 1, Sum: 1, Count: 1}}, 5*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	wantStart := time.Date(1969, 12, 31, 23, 55, 0, 0, time.UTC)
	if len(buckets) != 1 || !buckets[0].Start.Equal(wantStart) {
		t.Fatalf("pre-epoch bucket did not roll into its containing interval: %+v", buckets)
	}
}

func TestAlignedBucketStartRejectsUnderflow(t *testing.T) {
	if _, err := alignedBucketStart(-1<<63, 3); err == nil {
		t.Fatal("accepted a floor-aligned start before the timestamp range")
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

func TestRollupRejectsInfiniteBucketExtrema(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, value := range []float64{math.Inf(-1), math.Inf(1)} {
		bucket := Bucket{Start: start, End: start.Add(time.Minute), Min: value, Max: value, Sum: 1, Count: 1}
		if _, err := Rollup([]Bucket{bucket}, 5*time.Minute); err == nil {
			t.Errorf("Rollup accepted infinite extrema %v", value)
		}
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

func TestMetricContractReservesStorageLabelSlots(t *testing.T) {
	sample := Sample{Metric: "temperature_celsius", Unit: "celsius", Kind: Gauge, Time: time.Now(), Value: 20}
	sample.Labels = make(map[string]string, 14)
	for i := 0; i < 14; i++ {
		sample.Labels[fmt.Sprintf("label_%d", i)] = "synthetic"
	}
	if err := ValidateSamples([]Sample{sample}); err != nil {
		t.Fatalf("14 user labels should leave room for storage metadata: %v", err)
	}
	sample.Labels["label_14"] = "synthetic"
	if err := ValidateSamples([]Sample{sample}); err == nil {
		t.Fatal("expected rejection when storage metadata would exceed the label limit")
	}
}
