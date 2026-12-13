// Package benchmarkfixture provides deterministic synthetic observations for
// isolated HomeMonitor and Prometheus-path comparisons.
package benchmarkfixture

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Boym323/HomeMonitor/internal/series"
)

type Profile struct {
	Devices  int
	Gauges   int
	Counters int
	Interval time.Duration
}

func (p Profile) Validate() error {
	if p.Devices < 1 || p.Devices > 24 || p.Gauges < 1 || p.Gauges > 200 || p.Counters < 1 || p.Counters > 200 || p.Interval < time.Second || p.Interval > 24*time.Hour {
		return fmt.Errorf("invalid benchmark fixture profile")
	}
	if p.Devices*(p.Gauges+p.Counters) > 9600 {
		return fmt.Errorf("benchmark fixture exceeds 9600 active series")
	}
	return nil
}

func DeviceName(device int) string { return fmt.Sprintf("synthetic-%02d", device+1) }

func MetricName(kind series.Kind, index int) string {
	if kind == series.Counter {
		return fmt.Sprintf("hm_bench_counter_%03d_total", index)
	}
	return fmt.Sprintf("hm_bench_gauge_%03d", index)
}

func Value(kind series.Kind, device, index int, at time.Time) float64 {
	slot := at.UTC().Unix() / 60
	if kind == series.Counter {
		return float64(int64(device*100000+index*100) + slot)
	}
	return float64((device*17+index*13+int(slot%10000)*7)%10000) / 100
}

func Samples(at time.Time, device int, p Profile) []series.Sample {
	at = at.UTC()
	name := DeviceName(device)
	labels := map[string]string{"device": name, "collector": "http_json"}
	samples := make([]series.Sample, 0, p.Gauges+p.Counters)
	for i := 0; i < p.Gauges; i++ {
		samples = append(samples, series.Sample{Metric: MetricName(series.Gauge, i), Unit: "ratio", Kind: series.Gauge, Labels: clone(labels), Time: at, Value: Value(series.Gauge, device, i, at)})
	}
	for i := 0; i < p.Counters; i++ {
		samples = append(samples, series.Sample{Metric: MetricName(series.Counter, i), Unit: "items", Kind: series.Counter, Labels: clone(labels), Time: at, Value: Value(series.Counter, device, i, at)})
	}
	return samples
}

func clone(base map[string]string) map[string]string {
	labels := make(map[string]string, len(base))
	for key, value := range base {
		labels[key] = value
	}
	return labels
}

func Prometheus(at time.Time, p Profile) string {
	return PrometheusBurst(at, p, 1, time.Second)
}

// PrometheusBurst emits multiple distinct timestamped samples per active series.
// It uses high-entropy values only for bounded queue-capacity stress; performance
// runs must use the default one sample, which preserves Value's normal formula.
func PrometheusBurst(at time.Time, p Profile, samplesPerSeries int, interval time.Duration) string {
	at = at.UTC()
	if samplesPerSeries < 1 || samplesPerSeries > 16 || interval < time.Duration(samplesPerSeries)*time.Millisecond*2 {
		return ""
	}
	step := interval / time.Duration(samplesPerSeries*2)
	var out strings.Builder
	out.Grow(p.Devices * (p.Gauges + p.Counters) * samplesPerSeries * 128)
	for device := 0; device < p.Devices; device++ {
		deviceName := DeviceName(device)
		for i := 0; i < p.Gauges; i++ {
			metricName := MetricName(series.Gauge, i)
			for sample := 0; sample < samplesPerSeries; sample++ {
				sampleAt := at.Add(time.Duration(sample-samplesPerSeries+1) * step)
				value := Value(series.Gauge, device, i, sampleAt)
				if samplesPerSeries > 1 {
					value = burstValue(series.Gauge, device, i, sampleAt)
				}
				writePromSample(&out, metricName, deviceName, series.Gauge, device, i, sampleAt, sampleAt.UnixMilli(), value)
			}
		}
		for i := 0; i < p.Counters; i++ {
			metricName := MetricName(series.Counter, i)
			for sample := 0; sample < samplesPerSeries; sample++ {
				sampleAt := at.Add(time.Duration(sample-samplesPerSeries+1) * step)
				value := Value(series.Counter, device, i, sampleAt)
				if samplesPerSeries > 1 {
					value = burstValue(series.Counter, device, i, sampleAt)
				}
				writePromSample(&out, metricName, deviceName, series.Counter, device, i, sampleAt, sampleAt.UnixMilli(), value)
			}
		}
	}
	return out.String()
}

func burstValue(kind series.Kind, device, index int, at time.Time) float64 {
	x := uint64(at.UnixNano()) ^ uint64(device+1)*0x9e3779b97f4a7c15 ^ uint64(index+1)*0xbf58476d1ce4e5b9
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	noise := float64(x%1000) / 1000
	if kind == series.Counter {
		return float64(device*100000+index*100) + float64(at.UnixMilli()) + noise
	}
	return float64(x%1000000) / 100
}

func writePromSample(out *strings.Builder, metricName, deviceName string, kind series.Kind, device, index int, at time.Time, stamp int64, value float64) {
	unit := "ratio"
	if kind == series.Counter {
		unit = "items"
	}
	out.WriteString(metricName)
	out.WriteString(`{collector="http_json",device="`)
	out.WriteString(deviceName)
	out.WriteString(`",homemonitor_kind="`)
	out.WriteString(string(kind))
	out.WriteString(`",homemonitor_unit="`)
	out.WriteString(unit)
	out.WriteString(`"} `)
	out.WriteString(strconv.FormatFloat(value, 'g', -1, 64))
	out.WriteByte(' ')
	out.WriteString(strconv.FormatInt(stamp, 10))
	out.WriteByte('\n')
}

type JSONDocument struct {
	Meta struct {
		GeneratedAt string `json:"generated_at"`
		TimestampMS int64  `json:"sample_timestamp_ms"`
	} `json:"meta"`
	Data map[string]float64 `json:"data"`
}

func JSON(at time.Time, device, gauges, counters int) ([]byte, error) {
	if gauges < 1 || gauges > 128 || counters < 1 || counters > 128 || gauges+counters > 128 || device < 0 || device >= 24 {
		return nil, fmt.Errorf("HTTP JSON profile must contain 1..128 mappings for one device")
	}
	doc := JSONDocument{Data: make(map[string]float64, gauges+counters)}
	doc.Meta.GeneratedAt = at.UTC().Format(time.RFC3339Nano)
	doc.Meta.TimestampMS = at.UTC().UnixMilli()
	for i := 0; i < gauges; i++ {
		doc.Data[fmt.Sprintf("gauge_%03d", i)] = Value(series.Gauge, device, i, at)
	}
	for i := 0; i < counters; i++ {
		doc.Data[fmt.Sprintf("counter_%03d", i)] = Value(series.Counter, device, i, at)
	}
	return json.Marshal(doc)
}
