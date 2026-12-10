// Package series defines the storage-independent metric contract and rollups.
package series

import (
	"errors"
	"math"
	"sort"
	"time"
)

// Sample is a valid observation. Absence of a Sample represents missing data;
// callers must never synthesize zero-valued samples for collection failures.
type Sample struct {
	Time  time.Time
	Value float64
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
	buckets := make([]Bucket, 0, len(ordered))
	for _, sample := range ordered {
		if math.IsNaN(sample.Value) || math.IsInf(sample.Value, 0) {
			return nil, errors.New("sample value must be finite")
		}
		unixNano := sample.Time.UnixNano()
		bucketNano := unixNano - unixNano%int64(width)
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
		b.Count++
	}
	return buckets, nil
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
		if b.Count == 0 || !b.End.After(b.Start) || math.IsNaN(b.Min) || math.IsNaN(b.Max) || math.IsInf(b.Sum, 0) || b.End.Sub(b.Start) > width {
			return nil, errors.New("invalid bucket")
		}
		if !previousEnd.IsZero() && b.Start.Before(previousEnd) {
			return nil, errors.New("overlapping buckets")
		}
		previousEnd = b.End
		n := b.Start.UnixNano()
		start := time.Unix(0, n-n%int64(width)).UTC()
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
		dst.Count += b.Count
	}
	return out, nil
}
