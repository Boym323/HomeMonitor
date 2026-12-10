// Package victoria contains the minimal Community single-node HTTP adapter.
package victoria

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Boym323/HomeMonitor/internal/series"
)

type Sample = series.Sample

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
	if err := series.ValidateSamples(samples); err != nil {
		return err
	}
	var body strings.Builder
	for _, s := range samples {
		keys := make([]string, 0, len(s.Labels))
		for k := range s.Labels {
			if k == "homemonitor_kind" || k == "homemonitor_unit" {
				return fmt.Errorf("label %s is reserved", k)
			}
			keys = append(keys, k)
		}
		keys = append(keys, "homemonitor_kind")
		keys = append(keys, "homemonitor_unit")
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
				value := s.Labels[k]
				if k == "homemonitor_kind" {
					value = string(s.Kind)
				} else if k == "homemonitor_unit" {
					value = s.Unit
				}
				body.WriteString(escape(value))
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
	// The API may move its start backward by less than one graph interval so
	// query evaluation timestamps stay aligned to the requested end.
	if end.Sub(start) > 367*24*time.Hour {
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
