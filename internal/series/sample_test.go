package series

import (
	"fmt"
	"math"
	"testing"
	"time"
)

func TestMetricContractRejectsInvalidSeries(t *testing.T) {
	valid := Sample{Metric: "temperature_celsius", Unit: "celsius", Kind: Gauge, Labels: map[string]string{"device": "synthetic"}, Time: time.Now(), Value: 20}
	if err := ValidateSamples([]Sample{valid}); err != nil {
		t.Fatal(err)
	}
	invalid := valid
	invalid.Kind = "unknown"
	if err := ValidateSamples([]Sample{invalid}); err == nil {
		t.Fatal("expected kind validation error")
	}
	invalid = valid
	invalid.Value = math.Inf(1)
	if err := ValidateSamples([]Sample{invalid}); err == nil {
		t.Fatal("expected non-finite value validation error")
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
