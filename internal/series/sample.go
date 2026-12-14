// Package series defines the storage-independent metric data contract.
package series

import (
	"errors"
	"math"
	"regexp"
	"time"
)

// Sample is a valid observation. Absence of a Sample represents missing data;
// callers must never synthesize zero-valued samples for collection failures.
type Sample struct {
	Metric string            `json:"metric"`
	Unit   string            `json:"unit"`
	Kind   Kind              `json:"kind"`
	Labels map[string]string `json:"labels,omitempty"`
	Time   time.Time         `json:"time"`
	Value  float64           `json:"value"`
}

type Kind string

const (
	Gauge   Kind = "gauge"
	Counter Kind = "counter"
	State   Kind = "state"
)

var metricPattern = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)
var labelPattern = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)
var unitPattern = regexp.MustCompile(`^[a-zA-Z0-9._/%-]{1,32}$`)

// ValidateSamples enforces finite values, explicit metric metadata and bounded labels.
func ValidateSamples(samples []Sample) error {
	if len(samples) > 10000 {
		return errors.New("sample limit exceeded")
	}
	for _, s := range samples {
		if !metricPattern.MatchString(s.Metric) || !unitPattern.MatchString(s.Unit) {
			return errors.New("invalid metric identity or unit")
		}
		if s.Kind != Gauge && s.Kind != Counter && s.Kind != State {
			return errors.New("invalid metric kind")
		}
		if s.Time.IsZero() || math.IsNaN(s.Value) || math.IsInf(s.Value, 0) {
			return errors.New("invalid sample timestamp or value")
		}
		// Leave two slots for the storage adapter's kind and unit labels.
		if len(s.Labels) > 14 {
			return errors.New("too many sample labels")
		}
		for k, v := range s.Labels {
			if !labelPattern.MatchString(k) || len(v) > 256 || hasControl(v) {
				return errors.New("invalid or oversized sample label")
			}
		}
	}
	return nil
}

func hasControl(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}
