// Package gpsd collects a small privacy-preserving subset of GPSD JSON data.
package gpsd

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Boym323/HomeMonitor/internal/config"
	"github.com/Boym323/HomeMonitor/internal/series"
	"github.com/Boym323/HomeMonitor/internal/targetpolicy"
)

const (
	maxLineBytes  = 64 << 10
	maxReadBytes  = 256 << 10
	maxReadLines  = 32
	maxSatellites = 1024
	ioTimeout     = 5 * time.Second
)

type Collector struct {
	Sources map[string]string
	Now     func() time.Time
	Dialer  *net.Dialer
	Policy  *targetpolicy.Policy
}

func FromInventory(entries []config.Collector) (*Collector, error) {
	sources := make(map[string]string)
	for _, entry := range entries {
		if entry.Module != "gpsd" {
			continue
		}
		if _, exists := sources[entry.Target]; exists {
			return nil, errors.New("duplicate GPSD target")
		}
		sources[entry.Target] = entry.Endpoint
	}
	collector, err := New(sources)
	if err != nil {
		return nil, err
	}
	policy, err := targetpolicy.FromEnvironment()
	if err != nil {
		return nil, err
	}
	collector.Policy = policy
	return collector, nil
}

func New(sources map[string]string) (*Collector, error) {
	if len(sources) > 512 {
		return nil, errors.New("too many GPSD sources")
	}
	for target, endpoint := range sources {
		if target == "" {
			return nil, errors.New("GPSD target is required")
		}
		if _, err := parseEndpoint(endpoint); err != nil {
			return nil, err
		}
	}
	return &Collector{Sources: sources, Now: time.Now, Dialer: &net.Dialer{Timeout: 5 * time.Second}}, nil
}

func parseEndpoint(raw string) (string, error) {
	if len(raw) > 512 {
		return "", errors.New("GPSD endpoint exceeds limit")
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "tcp" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.Host == "" {
		return "", errors.New("GPSD endpoint must be tcp://host:port without path or query")
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil || host == "" {
		return "", errors.New("GPSD endpoint must include a host and port")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return "", errors.New("GPSD port must be between 1 and 65535")
	}
	return net.JoinHostPort(host, port), nil
}

func (c *Collector) Collect(ctx context.Context, target string) ([]series.Sample, error) {
	endpoint, ok := c.Sources[target]
	if !ok {
		return nil, errors.New("unknown GPSD target")
	}
	address, err := parseEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	readCtx, cancel := context.WithTimeout(ctx, ioTimeout)
	defer cancel()
	var conn net.Conn
	if c.Policy != nil {
		conn, err = c.Policy.DialContext(readCtx, "tcp", address)
	} else {
		dialer := c.Dialer
		if dialer == nil {
			dialer = &net.Dialer{Timeout: ioTimeout}
		}
		conn, err = dialer.DialContext(readCtx, "tcp", address)
	}
	if err != nil {
		return nil, errors.New("GPSD connection failed")
	}
	defer conn.Close()
	if deadline, ok := readCtx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	stopCancel := context.AfterFunc(readCtx, func() { _ = conn.SetDeadline(time.Now()) })
	defer stopCancel()
	if _, err := io.WriteString(conn, `?WATCH={"enable":true,"json":true};`+"\n"); err != nil {
		return nil, errors.New("GPSD watch request failed")
	}

	reader := bufio.NewReaderSize(conn, maxLineBytes)
	var mode, hdop, used float64
	haveMode, haveHDOP, haveUsed := false, false, false
	readBytes := 0
	for lines := 0; lines < maxReadLines && readBytes < maxReadBytes; lines++ {
		line, err := reader.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			return nil, errors.New("GPSD response line exceeds limit")
		}
		readBytes += len(line)
		if readBytes > maxReadBytes {
			return nil, errors.New("GPSD response exceeds limit")
		}
		if len(line) > maxLineBytes {
			return nil, errors.New("GPSD response line exceeds limit")
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, errors.New("GPSD response read failed")
		}
		if len(strings.TrimSpace(string(line))) > 0 {
			var message map[string]any
			decoder := json.NewDecoder(strings.NewReader(string(line)))
			decoder.UseNumber()
			if decoder.Decode(&message) == nil {
				switch message["class"] {
				case "TPV":
					if n, ok := number(message["mode"]); ok && n >= 0 && n <= 3 && n == float64(int(n)) {
						mode, haveMode = n, true
					}
					if n, ok := number(message["hdop"]); ok && n >= 0 {
						hdop, haveHDOP = n, true
					}
				case "SKY":
					if n, ok := number(message["hdop"]); ok && n >= 0 {
						hdop, haveHDOP = n, true
					}
					if n, ok := number(message["uSat"]); ok && n >= 0 && n <= maxSatellites && n == float64(int(n)) {
						used, haveUsed = n, true
					} else if satellites, ok := message["satellites"].([]any); ok {
						count := 0
						for _, item := range satellites {
							if sat, ok := item.(map[string]any); ok && sat["used"] == true {
								count++
							}
						}
						if count <= maxSatellites {
							used, haveUsed = float64(count), true
						}
					}
				}
			}
		}
		if haveMode && haveUsed {
			break
		}
		if errors.Is(err, io.EOF) {
			break
		}
	}
	if !haveMode && !haveUsed && !haveHDOP {
		return nil, errors.New("GPSD returned no supported telemetry")
	}
	now := time.Now
	if c.Now != nil {
		now = c.Now
	}
	stamp := now().UTC()
	labels := map[string]string{"device": target, "collector": "gpsd"}
	samples := make([]series.Sample, 0, 3)
	add := func(name, unit string, kind series.Kind, value float64) {
		samples = append(samples, series.Sample{Metric: name, Unit: unit, Kind: kind, Labels: labels, Time: stamp, Value: value})
	}
	if haveMode {
		add("gpsd_fix_mode", "state", series.State, mode)
	}
	if haveUsed {
		add("gpsd_satellites_used", "satellites", series.Gauge, used)
	}
	if haveHDOP {
		add("gpsd_hdop", "ratio", series.Gauge, hdop)
	}
	if err := series.ValidateSamples(samples); err != nil {
		return nil, errors.New("invalid GPSD telemetry")
	}
	return samples, nil
}

func number(raw any) (float64, bool) {
	n, ok := raw.(json.Number)
	if !ok {
		return 0, false
	}
	value, err := n.Float64()
	return value, err == nil
}
