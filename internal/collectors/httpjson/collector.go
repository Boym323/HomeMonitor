// Package httpjson collects bounded numeric fields from HTTP JSON and HTML sources.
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
	"unicode/utf8"

	"github.com/Boym323/HomeMonitor/internal/config"
	"github.com/Boym323/HomeMonitor/internal/series"
	"github.com/Boym323/HomeMonitor/internal/targetpolicy"
	xhtml "golang.org/x/net/html"
)

const maxResponseBytes = 1 << 20

var environmentName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)
var htmlIDPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.:-]{0,127}$`)

type Field struct {
	Name     string
	Unit     string
	Kind     series.Kind
	Path     string
	Selector string
}
type Source struct {
	Format   string
	URL      string
	TokenEnv string
	Fields   []Field
	Labels   map[string]string
}
type Collector struct {
	Sources map[string]Source
	HTTP    *http.Client
	Policy  *targetpolicy.Policy
	Now     func() time.Time
}

func FromInventory(entries []config.Collector) (*Collector, error) {
	sources := make(map[string]Source)
	for _, entry := range entries {
		if entry.Module != "http_json" && entry.Module != "http_html" {
			continue
		}
		fields := make([]Field, 0, len(entry.Metrics))
		for _, m := range entry.Metrics {
			fields = append(fields, Field{Name: m.Name, Unit: m.Unit, Kind: series.Kind(m.Kind), Path: m.Path, Selector: m.Selector})
		}
		sources[entry.Target] = Source{Format: entry.Module, URL: entry.Endpoint, TokenEnv: entry.TokenEnv, Fields: fields}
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
	collector.HTTP = newHTTPClient(policy)
	return collector, nil
}

func New(sources map[string]Source) (*Collector, error) {
	if len(sources) > 512 {
		return nil, errors.New("too many HTTP JSON sources")
	}
	normalizedSources := make(map[string]Source, len(sources))
	for target, source := range sources {
		if source.Format == "" {
			source.Format = "http_json"
		}
		normalizedSources[target] = source
	}
	sources = normalizedSources
	for target, source := range sources {
		if target == "" || len(source.Fields) == 0 || len(source.Fields) > 128 {
			return nil, errors.New("invalid HTTP source")
		}
		if source.Format == "http_html" && len(source.Fields) > 32 {
			return nil, errors.New("too many HTML field selectors")
		}
		u, err := url.Parse(source.URL)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Fragment != "" || u.RawQuery != "" {
			return nil, errors.New("source URL must be HTTP(S), without userinfo or query values")
		}
		if source.Format != "http_json" && source.Format != "http_html" {
			return nil, errors.New("unsupported HTTP source format")
		}
		if source.Format == "http_html" && u.Scheme != "https" {
			return nil, errors.New("HTML source must use HTTPS")
		}
		if source.TokenEnv != "" && (source.Format != "http_json" || !environmentName.MatchString(source.TokenEnv) || u.Scheme != "https") {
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
		baseLabels := map[string]string{"device": target, "collector": source.Format}
		for k, v := range source.Labels {
			baseLabels[k] = v
		}
		seen := make(map[string]struct{}, len(source.Fields))
		for _, field := range source.Fields {
			validPath := source.Format == "http_json" && field.Path != "" && field.Selector == "" || source.Format == "http_html" && htmlIDPattern.MatchString(field.Selector) && field.Path == ""
			if field.Name == "" || field.Unit == "" || !validPath || (field.Kind != series.Gauge && field.Kind != series.Counter && field.Kind != series.State) {
				return nil, errors.New("invalid HTTP field mapping")
			}
			if _, ok := seen[field.Name]; ok {
				return nil, errors.New("duplicate metric mapping")
			}
			seen[field.Name] = struct{}{}
			if err := series.ValidateSamples([]series.Sample{{Metric: field.Name, Unit: field.Unit, Kind: field.Kind, Labels: baseLabels, Time: time.Unix(1, 0), Value: 0}}); err != nil {
				return nil, errors.New("invalid HTTP metric mapping")
			}
		}
	}
	return &Collector{Sources: sources, HTTP: newHTTPClient(nil), Now: time.Now}, nil
}

func newHTTPClient(policy *targetpolicy.Policy) *http.Client {
	dial := (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	if policy != nil {
		dial = policy.DialContext
	}
	transport := &http.Transport{Proxy: nil, DialContext: dial, TLSHandshakeTimeout: 10 * time.Second, MaxConnsPerHost: 1, MaxIdleConnsPerHost: 1}
	return &http.Client{Timeout: 10 * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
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
	if source.Format == "http_html" {
		req.Header.Set("Accept", "text/html, application/xhtml+xml")
	} else {
		req.Header.Set("Accept", "application/json")
	}
	if source.TokenEnv != "" {
		token := os.Getenv(source.TokenEnv)
		if !validToken(token) {
			return nil, errors.New("HTTP JSON token environment variable is empty or invalid")
		}
		req.Header.Set("Authorization", "PVEAPIToken="+token)
	}
	client := c.HTTP
	if client == nil {
		client = newHTTPClient(c.Policy)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New("HTTP source request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP source returned HTTP %d", resp.StatusCode)
	}
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil || (source.Format == "http_json" && mediaType != "application/json" && !strings.HasSuffix(mediaType, "+json")) || (source.Format == "http_html" && mediaType != "text/html" && mediaType != "application/xhtml+xml") {
		return nil, errors.New("HTTP source returned an unsupported content type")
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return nil, errors.New("failed reading HTTP JSON response")
	}
	if len(data) > maxResponseBytes {
		return nil, errors.New("HTTP response exceeds 1 MiB")
	}
	var root any
	if source.Format == "http_json" {
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		if err := dec.Decode(&root); err != nil {
			return nil, errors.New("invalid HTTP JSON response")
		}
		var extra any
		if err := dec.Decode(&extra); err != io.EOF {
			return nil, errors.New("HTTP JSON response contains trailing data")
		}
	} else {
		if !utf8.Valid(data) {
			return nil, errors.New("HTML response must use UTF-8")
		}
		root, err = xhtml.Parse(bytes.NewReader(data))
		if err != nil {
			return nil, errors.New("invalid HTML response")
		}
	}
	var htmlValues map[string]string
	if source.Format == "http_html" {
		selectors := make([]string, 0, len(source.Fields))
		for _, field := range source.Fields {
			selectors = append(selectors, field.Selector)
		}
		htmlValues, err = htmlTextByIDs(root.(*xhtml.Node), selectors)
		if err != nil {
			return nil, errors.New("HTML fields are missing, ambiguous, or invalid")
		}
	}
	now := time.Now()
	if c.Now != nil {
		now = c.Now()
	}
	labels := map[string]string{"device": target, "collector": source.Format}
	for k, v := range source.Labels {
		labels[k] = v
	}
	samples := make([]series.Sample, 0, len(source.Fields))
	for _, field := range source.Fields {
		var number float64
		if source.Format == "http_json" {
			value, ok := lookup(root, field.Path)
			if !ok {
				return nil, fmt.Errorf("HTTP JSON field %q is missing", field.Name)
			}
			number, err = numeric(value, field.Kind)
		} else {
			number, err = strconv.ParseFloat(strings.TrimSpace(htmlValues[field.Selector]), 64)
		}
		if err != nil {
			return nil, fmt.Errorf("HTTP field %q is missing or not numeric", field.Name)
		}
		samples = append(samples, series.Sample{Metric: field.Name, Unit: field.Unit, Kind: field.Kind, Labels: labels, Time: now.UTC(), Value: number})
	}
	if err := series.ValidateSamples(samples); err != nil {
		return nil, fmt.Errorf("invalid HTTP observations: %w", err)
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

func htmlTextByIDs(root *xhtml.Node, ids []string) (map[string]string, error) {
	wanted := make(map[string]bool, len(ids))
	for _, id := range ids {
		wanted[id] = true
	}
	matches := make(map[string]*xhtml.Node, len(wanted))
	stack := []*xhtml.Node{root}
	for len(stack) > 0 {
		node := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if node.Type == xhtml.ElementNode {
			for _, attr := range node.Attr {
				if attr.Key == "id" && wanted[attr.Val] {
					if matches[attr.Val] != nil {
						return nil, errors.New("HTML element ID is ambiguous")
					}
					matches[attr.Val] = node
				}
			}
		}
		for child := node.LastChild; child != nil; child = child.PrevSibling {
			stack = append(stack, child)
		}
	}
	for id := range wanted {
		if matches[id] == nil {
			return nil, errors.New("HTML element ID is missing")
		}
	}
	values := make(map[string]string, len(matches))
	for id, match := range matches {
		var text strings.Builder
		stack = []*xhtml.Node{match}
		hasText := false
		for len(stack) > 0 {
			node := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			if node.Type == xhtml.TextNode {
				if hasText {
					text.WriteByte(' ')
				}
				text.WriteString(node.Data)
				hasText = true
				if text.Len() > 256 {
					return nil, errors.New("HTML field text exceeds limit")
				}
			}
			for child := node.LastChild; child != nil; child = child.PrevSibling {
				stack = append(stack, child)
			}
		}
		values[id] = text.String()
	}
	return values, nil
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
