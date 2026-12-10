// Package victoria contains the minimal Community single-node HTTP adapter.
package victoria

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

var metricName = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*$`)
var labelName = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

type Sample struct {
	Metric string
	Labels map[string]string
	Value  float64
	Time   time.Time
}

type Client struct {
	BaseURL string
	HTTP    *http.Client
}

func (c Client) client() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return &http.Client{Timeout: 10 * time.Second}
}

// Write sends at most 1 MiB of bounded Prometheus text exposition per request.
func (c Client) Write(ctx context.Context, samples []Sample) error {
	var body strings.Builder
	for _, s := range samples {
		if !metricName.MatchString(s.Metric) {
			return fmt.Errorf("invalid metric name")
		}
		if math.IsNaN(s.Value) || math.IsInf(s.Value, 0) {
			return fmt.Errorf("sample value must be finite")
		}
		keys := make([]string, 0, len(s.Labels))
		for k := range s.Labels {
			if !labelName.MatchString(k) {
				return fmt.Errorf("invalid label name")
			}
			if len(s.Labels[k]) > 256 {
				return fmt.Errorf("label value exceeds 256 bytes")
			}
			keys = append(keys, k)
		}
		if len(keys) > 16 {
			return fmt.Errorf("too many labels")
		}
		sort.Strings(keys)
		body.WriteString(s.Metric)
		if len(keys) > 0 {
			body.WriteByte('{')
			for i, k := range keys {
				if i > 0 {
					body.WriteByte(',')
				}
				body.WriteString(k)
				body.WriteString(`="`)
				body.WriteString(escape(s.Labels[k]))
				body.WriteByte('"')
			}
			body.WriteByte('}')
		}
		body.WriteByte(' ')
		body.WriteString(strconv.FormatFloat(s.Value, 'g', -1, 64))
		body.WriteByte(' ')
		body.WriteString(strconv.FormatInt(s.Time.UnixMilli(), 10))
		body.WriteByte('\n')
		if body.Len() > 1<<20 {
			return fmt.Errorf("write payload exceeds 1 MiB")
		}
	}
	if len(samples) == 0 {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.BaseURL, "/")+"/api/v1/import/prometheus", strings.NewReader(body.String()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "text/plain; version=0.0.4")
	resp, err := c.client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("VictoriaMetrics write returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func escape(s string) string { return strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`).Replace(s) }

// QueryRange requests a bounded Prometheus-compatible range query. It returns
// raw JSON so the API layer can decode only the response shape it exposes.
func (c Client) QueryRange(ctx context.Context, query string, start, end time.Time, step time.Duration) ([]byte, error) {
	if strings.TrimSpace(query) == "" || len(query) > 2048 {
		return nil, fmt.Errorf("invalid query")
	}
	if end.Before(start) || step < time.Second || step > 24*time.Hour {
		return nil, fmt.Errorf("invalid range")
	}
	if end.Sub(start) > 366*24*time.Hour {
		return nil, fmt.Errorf("range exceeds one year")
	}
	u, err := url.Parse(strings.TrimRight(c.BaseURL, "/") + "/api/v1/query_range")
	if err != nil {
		return nil, err
	}
	q := u.Query()
	q.Set("query", query)
	q.Set("start", start.UTC().Format(time.RFC3339Nano))
	q.Set("end", end.UTC().Format(time.RFC3339Nano))
	q.Set("step", step.String())
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.client().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > 8<<20 {
		return nil, fmt.Errorf("query response exceeds 8 MiB")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("VictoriaMetrics query returned HTTP %d", resp.StatusCode)
	}
	return data, nil
}
