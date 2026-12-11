// Package chrony collects clock tracking metrics through chrony's local CLI.
package chrony

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"io"
	"math"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Boym323/HomeMonitor/internal/config"
	"github.com/Boym323/HomeMonitor/internal/series"
)

const maxOutputBytes = 4096

type Source struct {
	Socket  string
	Timeout time.Duration
}

type Collector struct {
	Sources map[string]Source
	Now     func() time.Time
	Binary  string // injectable for synthetic command fixtures
}

func FromInventory(entries []config.Collector) (*Collector, error) {
	sources := make(map[string]Source)
	for _, entry := range entries {
		if entry.Module != "chrony" {
			continue
		}
		if _, ok := sources[entry.Target]; ok {
			return nil, errors.New("duplicate Chrony target")
		}
		sources[entry.Target] = Source{Socket: entry.Endpoint, Timeout: time.Duration(entry.Timeout)}
	}
	return New(sources)
}

func New(sources map[string]Source) (*Collector, error) {
	if len(sources) > 512 {
		return nil, errors.New("too many Chrony sources")
	}
	copySources := make(map[string]Source, len(sources))
	for target, source := range sources {
		if target == "" || config.ValidateChronyEndpoint(source.Socket) != nil || source.Timeout <= 0 || source.Timeout > 15*time.Second {
			return nil, errors.New("invalid Chrony source")
		}
		copySources[target] = source
	}
	return &Collector{Sources: copySources, Now: time.Now}, nil
}

func (c *Collector) Collect(ctx context.Context, target string) ([]series.Sample, error) {
	source, ok := c.Sources[target]
	if !ok {
		return nil, errors.New("unknown Chrony target")
	}
	u, _ := url.Parse(source.Socket)
	ctx, cancel := context.WithTimeout(ctx, source.Timeout)
	defer cancel()
	binary := c.Binary
	if binary == "" {
		binary = findChronyc()
	}
	if binary == "" {
		return nil, errors.New("Chrony client is unavailable")
	}
	cmd := exec.CommandContext(ctx, binary, "-n", "-c", "-h", u.Path, "tracking")
	cmd.Env = []string{"PATH=/usr/bin:/bin", "LANG=C"}
	var output boundedBuffer
	cmd.Stdout = &output
	cmd.Stderr = io.Discard
	if err := cmd.Run(); err != nil {
		return nil, errors.New("Chrony tracking query failed")
	}
	values, err := parseTracking(output.Bytes())
	if err != nil {
		return nil, err
	}
	now := time.Now()
	if c.Now != nil {
		now = c.Now()
	}
	metrics := []struct {
		name, unit string
		value      float64
	}{
		{"chrony_stratum", "stratum", values.stratum},
		{"chrony_system_offset_seconds", "seconds", values.systemOffset},
		{"chrony_last_offset_seconds", "seconds", values.lastOffset},
		{"chrony_rms_offset_seconds", "seconds", values.rmsOffset},
		{"chrony_frequency_ppm", "ppm", values.frequency},
		{"chrony_root_delay_seconds", "seconds", values.rootDelay},
		{"chrony_root_dispersion_seconds", "seconds", values.rootDispersion},
		{"chrony_update_interval_seconds", "seconds", values.updateInterval},
	}
	samples := make([]series.Sample, 0, len(metrics)+1)
	for _, metric := range metrics {
		samples = append(samples, series.Sample{Metric: metric.name, Unit: metric.unit, Kind: series.Gauge, Labels: map[string]string{"collector": "chrony"}, Time: now.UTC(), Value: metric.value})
	}
	syncState := 0.0
	if values.leapStatus == "Normal" {
		syncState = 1
	}
	samples = append(samples, series.Sample{Metric: "chrony_synchronized", Unit: "state", Kind: series.State, Labels: map[string]string{"collector": "chrony"}, Time: now.UTC(), Value: syncState})
	return samples, nil
}

func findChronyc() string {
	for _, dir := range []string{"/usr/bin", "/bin", "/usr/local/bin", "/usr/sbin", "/sbin"} {
		path := filepath.Join(dir, "chronyc")
		info, err := os.Stat(path)
		if err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0111 != 0 {
			return path
		}
	}
	return ""
}

type tracking struct {
	stratum, systemOffset, lastOffset, rmsOffset float64
	frequency, rootDelay, rootDispersion         float64
	updateInterval                               float64
	leapStatus                                   string
}

func parseTracking(data []byte) (tracking, error) {
	if len(data) == 0 || len(data) > maxOutputBytes || !strings.Contains(string(data), "\n") {
		return tracking{}, errors.New("invalid Chrony tracking response")
	}
	r := csv.NewReader(bytes.NewReader(data))
	r.FieldsPerRecord = 14
	fields, err := r.Read()
	if err != nil || len(fields) != 14 {
		return tracking{}, errors.New("invalid Chrony tracking response")
	}
	if _, err := r.Read(); err != io.EOF {
		return tracking{}, errors.New("Chrony returned multiple tracking records")
	}
	var out tracking
	indices := []struct {
		index int
		dst   *float64
	}{
		{2, &out.stratum}, {4, &out.systemOffset}, {5, &out.lastOffset},
		{6, &out.rmsOffset}, {7, &out.frequency}, {10, &out.rootDelay},
		{11, &out.rootDispersion}, {12, &out.updateInterval},
	}
	for _, field := range indices {
		value, err := strconv.ParseFloat(fields[field.index], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
			return tracking{}, errors.New("Chrony returned a non-numeric tracking field")
		}
		*field.dst = value
	}
	if out.stratum < 0 || out.stratum > 16 || out.updateInterval < 0 || len(fields[13]) > 64 {
		return tracking{}, errors.New("Chrony returned invalid tracking values")
	}
	switch fields[13] {
	case "Normal", "Insert second", "Delete second", "Not synchronised":
	default:
		return tracking{}, errors.New("Chrony returned an unsupported synchronization status")
	}
	out.leapStatus = fields[13]
	return out, nil
}

type boundedBuffer struct{ bytes.Buffer }

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if len(p) > maxOutputBytes-b.Len() {
		return 0, errors.New("Chrony output exceeds limit")
	}
	return b.Buffer.Write(p)
}
