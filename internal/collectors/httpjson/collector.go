// Package httpjson collects bounded numeric fields from configured HTTP JSON sources.
package httpjson

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Boym323/HomeMonitor/internal/config"
	"github.com/Boym323/HomeMonitor/internal/series"
)

const maxResponseBytes = 1 << 20

var environmentName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)

type Field struct {
	Name string
	Unit string
	Kind series.Kind
	Path string
}
type Source struct {
	URL      string
	TokenEnv string
	Fields   []Field
	Labels   map[string]string
}
type Collector struct {
	Sources map[string]Source
	HTTP    *http.Client
	Now     func() time.Time
}

func FromInventory(entries []config.Collector) (*Collector, error) {
	sources := make(map[string]Source)
	for _, entry := range entries {
		if entry.Module != "http_json" {
			continue
		}
		fields := make([]Field, 0, len(entry.Metrics))
		for _, m := range entry.Metrics {
			fields = append(fields, Field{Name: m.Name, Unit: m.Unit, Kind: series.Kind(m.Kind), Path: m.Path})
		}
		sources[entry.Target] = Source{URL: entry.Endpoint, TokenEnv: entry.TokenEnv, Fields: fields}
	}
	return New(sources)
}

func New(sources map[string]Source) (*Collector, error) {
	if len(sources) > 512 {
		return nil, errors.New("too many HTTP JSON sources")
	}
	for target, source := range sources {
		if target == "" || len(source.Fields) == 0 || len(source.Fields) > 128 {
			return nil, errors.New("invalid HTTP JSON source")
		}
		u, err := url.Parse(source.URL)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Fragment != "" || u.RawQuery != "" {
			return nil, errors.New("source URL must be HTTP(S), without userinfo or query values")
		}
		if source.TokenEnv != "" && (!environmentName.MatchString(source.TokenEnv) || u.Scheme != "https") {
			return nil, errors.New("token environment requires a valid name and HTTPS source")
		}
		if _, reserved := source.Labels["device"]; reserved {
			return nil, errors.New("source labels cannot override device identity")
		}
		if _, reserved := source.Labels["collector"]; reserved {
			return nil, errors.New("source labels cannot override collector identity")
		}
		if len(source.Labels) > 12 {
			return nil, errors.New("too many source labels")
		}
		baseLabels := map[string]string{"device": target, "collector": "http_json"}
		for k, v := range source.Labels {
			baseLabels[k] = v
		}
		seen := make(map[string]struct{}, len(source.Fields))
		for _, field := range source.Fields {
			if field.Name == "" || field.Unit == "" || field.Path == "" || (field.Kind != series.Gauge && field.Kind != series.Counter && field.Kind != series.State) {
				return nil, errors.New("invalid HTTP JSON field mapping")
			}
			if _, ok := seen[field.Name]; ok {
				return nil, errors.New("duplicate metric mapping")
			}
			seen[field.Name] = struct{}{}
			if err := series.ValidateSamples([]series.Sample{{Metric: field.Name, Unit: field.Unit, Kind: field.Kind, Labels: baseLabels, Time: time.Unix(1, 0), Value: 0}}); err != nil {
				return nil, errors.New("invalid HTTP JSON metric mapping")
			}
		}
	}
	transport := &http.Transport{Proxy: nil, DialContext: (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext, TLSHandshakeTimeout: 10 * time.Second, MaxConnsPerHost: 1, MaxIdleConnsPerHost: 1}
	client := &http.Client{Timeout: 10 * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Collector{Sources: sources, HTTP: client, Now: time.Now}, nil
}

func (c *Collector) Collect(ctx context.Context, target string) ([]series.Sample, error) {
	source, ok := c.Sources[target]
	if !ok {
		return nil, errors.New("unknown HTTP JSON target")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, source.URL, nil)
	if err != nil {
		return nil, errors.New("invalid HTTP JSON request")
	}
	req.Header.Set("Accept", "application/json")
	if source.TokenEnv != "" {
		token := os.Getenv(source.TokenEnv)
		if !validToken(token) {
			return nil, errors.New("HTTP JSON token environment variable is empty or invalid")
		}
		req.Header.Set("Authorization", "PVEAPIToken="+token)
	}
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New("HTTP JSON request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP JSON source returned HTTP %d", resp.StatusCode)
	}
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" && !strings.HasSuffix(mediaType, "+json") {
		return nil, errors.New("HTTP JSON source returned a non-JSON content type")
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, errors.New("failed reading HTTP JSON response")
	}
	if len(data) > maxResponseBytes {
		return nil, errors.New("HTTP JSON response exceeds 1 MiB")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, errors.New("invalid HTTP JSON response")
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("HTTP JSON response contains trailing data")
	}
	now := time.Now()
	if c.Now != nil {
		now = c.Now()
	}
	labels := map[string]string{"device": target, "collector": "http_json"}
	for k, v := range source.Labels {
		labels[k] = v
	}
	samples := make([]series.Sample, 0, len(source.Fields))
	for _, field := range source.Fields {
		value, ok := lookup(root, field.Path)
		if !ok {
			return nil, fmt.Errorf("HTTP JSON field %q is missing", field.Name)
		}
		number, err := numeric(value, field.Kind)
		if err != nil {
			return nil, fmt.Errorf("HTTP JSON field %q is not numeric", field.Name)
		}
		samples = append(samples, series.Sample{Metric: field.Name, Unit: field.Unit, Kind: field.Kind, Labels: labels, Time: now.UTC(), Value: number})
	}
	if err := series.ValidateSamples(samples); err != nil {
		return nil, fmt.Errorf("invalid HTTP JSON observations: %w", err)
	}
	return samples, nil
}

func lookup(root any, path string) (any, bool) {
	current := root
	for _, part := range strings.Split(path, ".") {
		switch value := current.(type) {
		case map[string]any:
			var ok bool
			current, ok = value[part]
			if !ok {
				return nil, false
			}
		case []any:
			index, err := strconv.Atoi(part)
			if err != nil || index < 0 || index >= len(value) {
				return nil, false
			}
			current = value[index]
		default:
			return nil, false
		}
	}
	return current, true
}

func validToken(token string) bool {
	if len(token) == 0 || len(token) > 512 || strings.TrimSpace(token) != token {
		return false
	}
	for _, r := range token {
		if r < 0x21 || r > 0x7e {
			return false
		}
	}
	return true
}
func numeric(value any, kind series.Kind) (float64, error) {
	switch v := value.(type) {
	case json.Number:
		n, err := v.Float64()
		if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
			return 0, errors.New("non-finite")
		}
		return n, nil
	case bool:
		if kind != series.State {
			return 0, errors.New("boolean is valid only for state metrics")
		}
		if v {
			return 1, nil
		}
		return 0, nil
	default:
		return 0, errors.New("not a number")
	}
}
