// Package series defines the storage-independent metric contract and rollups.
package series

import (
	"errors"
	"math"
	"regexp"
	"sort"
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

// Bucket summarizes samples in the half-open interval [Start, End).
type Bucket struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
	Min   float64   `json:"min"`
	Max   float64   `json:"max"`
	Sum   float64   `json:"-"`
	Count uint64    `json:"count"`
}

func (b Bucket) Avg() float64 {
	if b.Count == 0 {
		return math.NaN()
	}
	return b.Sum / float64(b.Count)
}

// Aggregate groups valid samples into UTC-aligned fixed-width buckets. Empty
// buckets are omitted, preserving gaps. Duplicate timestamps are retained as
// distinct observations; non-finite values and non-positive widths are errors.
func Aggregate(samples []Sample, width time.Duration) ([]Bucket, error) {
	if width <= 0 {
		return nil, errors.New("bucket width must be positive")
	}
	ordered := append([]Sample(nil), samples...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Time.Before(ordered[j].Time) })
	if len(ordered) > 1 {
		for _, s := range ordered[1:] {
			if s.Metric != ordered[0].Metric || s.Unit != ordered[0].Unit || s.Kind != ordered[0].Kind || !equalLabels(s.Labels, ordered[0].Labels) {
				return nil, errors.New("aggregate input contains multiple series")
			}
		}
	}
	buckets := make([]Bucket, 0, len(ordered))
	for _, sample := range ordered {
		if math.IsNaN(sample.Value) || math.IsInf(sample.Value, 0) {
			return nil, errors.New("sample value must be finite")
		}
		bucketNano, err := alignedBucketStart(sample.Time.UnixNano(), int64(width))
		if err != nil {
			return nil, err
		}
		start := time.Unix(0, bucketNano).UTC()
		if len(buckets) == 0 || !buckets[len(buckets)-1].Start.Equal(start) {
			buckets = append(buckets, Bucket{Start: start, End: start.Add(width), Min: sample.Value, Max: sample.Value})
		}
		b := &buckets[len(buckets)-1]
		if sample.Value < b.Min {
			b.Min = sample.Value
		}
		if sample.Value > b.Max {
			b.Max = sample.Value
		}
		b.Sum += sample.Value
		if math.IsInf(b.Sum, 0) {
			return nil, errors.New("bucket sum overflow")
		}
		b.Count++
	}
	return buckets, nil
}

func alignedBucketStart(unixNano, width int64) (int64, error) {
	remainder := unixNano % width
	start := unixNano - remainder
	if remainder < 0 {
		const minInt64 = -1 << 63
		if start < minInt64+width {
			return 0, errors.New("bucket start is outside the timestamp range")
		}
		start -= width
	}
	return start, nil
}

func equalLabels(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// Rollup combines smaller non-overlapping summaries into UTC-aligned wider
// buckets. It weights averages by count and preserves gaps between children.
func Rollup(input []Bucket, width time.Duration) ([]Bucket, error) {
	if width <= 0 {
		return nil, errors.New("bucket width must be positive")
	}
	ordered := append([]Bucket(nil), input...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Start.Before(ordered[j].Start) })
	out := make([]Bucket, 0, len(ordered))
	var previousEnd time.Time
	for _, b := range ordered {
		if b.Count == 0 || !b.End.After(b.Start) || math.IsNaN(b.Min) || math.IsNaN(b.Max) || math.IsInf(b.Min, 0) || math.IsInf(b.Max, 0) || b.Min > b.Max || math.IsNaN(b.Sum) || math.IsInf(b.Sum, 0) || b.End.Sub(b.Start) > width {
			return nil, errors.New("invalid bucket")
		}
		if !previousEnd.IsZero() && b.Start.Before(previousEnd) {
			return nil, errors.New("overlapping buckets")
		}
		previousEnd = b.End
		startNano, err := alignedBucketStart(b.Start.UnixNano(), int64(width))
		if err != nil {
			return nil, err
		}
		start := time.Unix(0, startNano).UTC()
		if b.Start.Before(start) || b.End.After(start.Add(width)) {
			return nil, errors.New("bucket crosses rollup boundary")
		}
		if len(out) == 0 || !out[len(out)-1].Start.Equal(start) {
			out = append(out, Bucket{Start: start, End: start.Add(width), Min: b.Min, Max: b.Max})
		}
		dst := &out[len(out)-1]
		if b.Min < dst.Min {
			dst.Min = b.Min
		}
		if b.Max > dst.Max {
			dst.Max = b.Max
		}
		dst.Sum += b.Sum
		if math.IsInf(dst.Sum, 0) {
			return nil, errors.New("rollup sum overflow")
		}
		dst.Count += b.Count
	}
	return out, nil
}
