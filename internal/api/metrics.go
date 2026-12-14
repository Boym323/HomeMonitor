// Package api exposes bounded monitoring queries and authenticated configuration operations.
package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

type Querier interface {
	QueryRange(ctx context.Context, query string, start, end time.Time, step time.Duration) ([]byte, error)
}

type SeriesCatalog interface {
	Series(ctx context.Context, start, end time.Time) ([]map[string]string, error)
}
type CurrentSamples interface {
	CurrentSamples(ctx context.Context, at time.Time) ([]byte, error)
}
type LastSampleTimes interface {
	LastSampleTimes(ctx context.Context, at time.Time) ([]byte, error)
}

type RuntimeStatus struct {
	Collectors           any  `json:"collectors"`
	Devices              any  `json:"devices"`
	Incidents            any  `json:"incidents"`
	MetricQueue          any  `json:"metric_queue,omitempty"`
	System               any  `json:"system,omitempty"`
	IncidentJournalError bool `json:"incident_journal_error"`
}

type StatusProvider interface {
	RuntimeStatus(context.Context) (RuntimeStatus, error)
	IncidentHistory(context.Context, int) (any, error)
}

// AdminService delegates configuration access to the poller, which owns the
// inventory file and scheduler. Secret values are never part of this contract.
type AdminService interface {
	ReadConfig(context.Context) ([]byte, error)
	ValidateConfig(context.Context, []byte) error
	SaveConfig(context.Context, []byte, string) error
	TestConfig(context.Context, []byte, string) error
}

type Handler struct {
	Store                Querier
	Now                  func() time.Time
	StatusProvider       StatusProvider
	Admin                AdminService
	AdminToken           string
	CollectorStatus      func() any
	DeviceStatus         func() any
	IncidentStatus       func() any
	IncidentHistory      func(int) (any, error)
	IncidentJournalError func() bool
	MetricQueueStatus    func() any
	SystemStatus         func() any
	querySem             chan struct{}
}

var metricName = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]{0,127}$`)
var deviceName = regexp.MustCompile(`^[a-zA-Z0-9_.:-]{1,128}$`)
var collectorIDPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)
var configVersionPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)

var ErrConfigConflict = errors.New("configuration changed since it was read")

func (h Handler) Routes() http.Handler {
	h.querySem = make(chan struct{}, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /api/v1/readyz", func(w http.ResponseWriter, r *http.Request) {
		if h.Store == nil {
			http.Error(w, "storage unavailable", http.StatusServiceUnavailable)
			return
		}
		select {
		case h.querySem <- struct{}{}:
			defer func() { <-h.querySem }()
		default:
			http.Error(w, "storage query capacity reached", http.StatusServiceUnavailable)
			return
		}
		now := time.Now()
		if h.Now != nil {
			now = h.Now()
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		data, err := h.Store.QueryRange(ctx, "vector(1)", now.Add(-time.Second), now, time.Second)
		var matrix queryMatrix
		if err != nil || json.Unmarshal(data, &matrix) != nil || matrix.Status != "success" {
			http.Error(w, "storage unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready\n"))
	})
	mux.HandleFunc("GET /api/v1/status", func(w http.ResponseWriter, r *http.Request) {
		if h.StatusProvider != nil {
			status, err := h.StatusProvider.RuntimeStatus(r.Context())
			if err != nil {
				http.Error(w, "collector status unavailable", http.StatusServiceUnavailable)
				return
			}
			writeJSON(w, http.StatusOK, status)
			return
		}
		status := any(map[string]string{})
		if h.CollectorStatus != nil {
			status = h.CollectorStatus()
		}
		devices := any(map[string]string{})
		if h.DeviceStatus != nil {
			devices = h.DeviceStatus()
		}
		incidents := any([]string{})
		if h.IncidentStatus != nil {
			incidents = h.IncidentStatus()
		}
		journalError := false
		if h.IncidentJournalError != nil {
			journalError = h.IncidentJournalError()
		}
		payload := map[string]any{"collectors": status, "devices": devices, "incidents": incidents, "incident_journal_error": journalError}
		if h.MetricQueueStatus != nil {
			payload["metric_queue"] = h.MetricQueueStatus()
		}
		if h.SystemStatus != nil {
			payload["system"] = h.SystemStatus()
		}
		writeJSON(w, http.StatusOK, payload)
	})
	mux.HandleFunc("GET /api/v1/incidents", func(w http.ResponseWriter, r *http.Request) {
		for key, values := range r.URL.Query() {
			if key != "limit" || len(values) != 1 {
				http.Error(w, "invalid query parameters", http.StatusBadRequest)
				return
			}
		}
		limit := 100
		if raw := r.URL.Query().Get("limit"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > 1000 {
				http.Error(w, "limit must be 1..1000", http.StatusBadRequest)
				return
			}
			limit = n
		}
		if h.StatusProvider != nil {
			items, err := h.StatusProvider.IncidentHistory(r.Context(), limit)
			if err != nil {
				http.Error(w, "incident history unavailable", http.StatusServiceUnavailable)
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"incidents": items})
			return
		}
		if h.IncidentHistory == nil {
			writeJSON(w, http.StatusOK, map[string]any{"incidents": []string{}})
			return
		}
		items, err := h.IncidentHistory(limit)
		if err != nil {
			http.Error(w, "incident history unavailable", http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"incidents": items})
	})
	mux.HandleFunc("GET /api/v1/metrics", h.metrics)
	mux.HandleFunc("GET /api/v1/catalog", h.catalog)
	mux.HandleFunc("GET /api/v1/admin/config", h.adminReadConfig)
	mux.HandleFunc("POST /api/v1/admin/config/validate", h.adminConfigAction("validate"))
	mux.HandleFunc("POST /api/v1/admin/config/test", h.adminConfigAction("test"))
	mux.HandleFunc("PUT /api/v1/admin/config", h.adminConfigAction("save"))
	return SecureHeaders(mux)
}

type configRequest struct {
	YAML        string `json:"yaml"`
	CollectorID string `json:"collector_id,omitempty"`
	Version     string `json:"version,omitempty"`
}

func (h Handler) adminReadConfig(w http.ResponseWriter, r *http.Request) {
	if !h.authorizeAdmin(w, r, false) {
		return
	}
	if h.Admin == nil {
		http.Error(w, "configuration management unavailable", http.StatusServiceUnavailable)
		return
	}
	data, err := h.Admin.ReadConfig(r.Context())
	if err != nil {
		http.Error(w, "configuration unavailable", http.StatusServiceUnavailable)
		return
	}
	digest := sha256.Sum256(data)
	writeJSON(w, http.StatusOK, configRequest{YAML: string(data), Version: hex.EncodeToString(digest[:])})
}

func (h Handler) adminConfigAction(action string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !h.authorizeAdmin(w, r, true) {
			return
		}
		if h.Admin == nil {
			http.Error(w, "configuration management unavailable", http.StatusServiceUnavailable)
			return
		}
		if r.URL.RawQuery != "" || r.Header.Get("Content-Type") != "application/json" {
			http.Error(w, "invalid configuration request", http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, (1<<20)+1))
		if err != nil || len(body) > 1<<20 {
			http.Error(w, "configuration exceeds size limit", http.StatusRequestEntityTooLarge)
			return
		}
		var request configRequest
		decoder := json.NewDecoder(strings.NewReader(string(body)))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&request) != nil || strings.TrimSpace(request.YAML) == "" {
			http.Error(w, "invalid configuration request", http.StatusBadRequest)
			return
		}
		var extra any
		if decoder.Decode(&extra) != io.EOF {
			http.Error(w, "invalid configuration request", http.StatusBadRequest)
			return
		}
		if action != "test" && request.CollectorID != "" {
			http.Error(w, "collector id is only valid for a connection test", http.StatusBadRequest)
			return
		}
		if action != "save" && request.Version != "" {
			http.Error(w, "configuration version is only valid for a save", http.StatusBadRequest)
			return
		}
		var result error
		switch action {
		case "validate":
			result = h.Admin.ValidateConfig(r.Context(), []byte(request.YAML))
		case "test":
			if !collectorIDPattern.MatchString(request.CollectorID) {
				http.Error(w, "collector id is required for a connection test", http.StatusBadRequest)
				return
			}
			result = h.Admin.TestConfig(r.Context(), []byte(request.YAML), request.CollectorID)
		case "save":
			if !configVersionPattern.MatchString(request.Version) {
				http.Error(w, "configuration version is required", http.StatusPreconditionRequired)
				return
			}
			result = h.Admin.SaveConfig(r.Context(), []byte(request.YAML), request.Version)
		}
		if result != nil {
			status := http.StatusUnprocessableEntity
			if action == "test" {
				status = http.StatusBadGateway
			} else if errors.Is(result, ErrConfigConflict) {
				status = http.StatusConflict
			}
			http.Error(w, "configuration operation rejected", status)
			return
		}
		states := map[string]string{"validate": "validated", "test": "tested", "save": "saved"}
		response := map[string]string{"status": states[action]}
		if action == "save" {
			data, err := h.Admin.ReadConfig(r.Context())
			if err != nil {
				http.Error(w, "saved configuration could not be read back", http.StatusServiceUnavailable)
				return
			}
			digest := sha256.Sum256(data)
			response["version"] = hex.EncodeToString(digest[:])
		}
		writeJSON(w, http.StatusOK, response)
	}
}

func (h Handler) authorizeAdmin(w http.ResponseWriter, r *http.Request, change bool) bool {
	if len(h.AdminToken) < 32 {
		http.Error(w, "administration is disabled", http.StatusServiceUnavailable)
		return false
	}
	authorization := r.Header.Get("Authorization")
	provided := ""
	if strings.HasPrefix(authorization, "Bearer ") {
		provided = strings.TrimPrefix(authorization, "Bearer ")
	}
	if len(provided) != len(h.AdminToken) || subtle.ConstantTimeCompare([]byte(provided), []byte(h.AdminToken)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return false
	}
	if change {
		origin, err := url.Parse(r.Header.Get("Origin"))
		scheme := "http"
		if r.TLS != nil {
			scheme = "https"
		}
		if err != nil || origin.Scheme != scheme || !strings.EqualFold(origin.Host, r.Host) || origin.User != nil || origin.Path != "" || origin.RawQuery != "" || origin.Fragment != "" || r.Header.Get("X-HomeMonitor-Request") != "1" {
			http.Error(w, "request origin rejected", http.StatusForbidden)
			return false
		}
	}
	return true
}

type catalogMetric struct {
	Name         string   `json:"name"`
	Device       string   `json:"device"`
	Unit         string   `json:"unit"`
	Kind         string   `json:"kind"`
	LastValue    *float64 `json:"last_value"`
	LastAt       string   `json:"last_at,omitempty"`
	LastSampleAt string   `json:"last_sample_at,omitempty"`
}

func (h Handler) catalog(w http.ResponseWriter, r *http.Request) {
	if len(r.URL.Query()) != 0 {
		http.Error(w, "catalog does not accept query parameters", http.StatusBadRequest)
		return
	}
	store, ok := h.Store.(SeriesCatalog)
	if !ok {
		http.Error(w, "metric catalog unavailable", http.StatusServiceUnavailable)
		return
	}
	now := time.Now()
	if h.Now != nil {
		now = h.Now()
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	select {
	case h.querySem <- struct{}{}:
		defer func() { <-h.querySem }()
	default:
		http.Error(w, "query capacity reached", http.StatusTooManyRequests)
		return
	}
	rows, err := store.Series(ctx, now.Add(-366*24*time.Hour), now)
	if err != nil {
		http.Error(w, "metric catalog unavailable", http.StatusServiceUnavailable)
		return
	}
	latest := make(map[string]struct {
		value float64
		at    string
	})
	if current, ok := h.Store.(CurrentSamples); ok {
		if data, queryErr := current.CurrentSamples(ctx, now); queryErr == nil {
			var vector struct {
				Status string `json:"status"`
				Data   struct {
					Result []struct {
						Metric map[string]string `json:"metric"`
						Value  []json.RawMessage `json:"value"`
					} `json:"result"`
				} `json:"data"`
			}
			if json.Unmarshal(data, &vector) == nil && vector.Status == "success" {
				for _, row := range vector.Data.Result {
					if len(row.Value) != 2 {
						continue
					}
					var ts float64
					if json.Unmarshal(row.Value[0], &ts) != nil {
						continue
					}
					value, ok := graphPointNumber(row.Value[1])
					if !ok {
						continue
					}
					latest[row.Metric["__name__"]+"\x00"+row.Metric["device"]] = struct {
						value float64
						at    string
					}{value, time.Unix(int64(ts), int64((ts-float64(int64(ts)))*1e9)).UTC().Format(time.RFC3339)}
				}
			}
		}
	}
	lastSampleAt := make(map[string]string)
	if sampleTimes, ok := h.Store.(LastSampleTimes); ok {
		if data, queryErr := sampleTimes.LastSampleTimes(ctx, now); queryErr == nil {
			var vector struct {
				Status string `json:"status"`
				Data   struct {
					Result []struct {
						Metric map[string]string `json:"metric"`
						Value  []json.RawMessage `json:"value"`
					} `json:"result"`
				} `json:"data"`
			}
			if json.Unmarshal(data, &vector) == nil && vector.Status == "success" {
				unique := uniqueMetricLabelSets(rows)
				for _, row := range vector.Data.Result {
					if len(row.Value) != 2 {
						continue
					}
					seconds, valid := graphPointNumber(row.Value[1])
					if !valid || seconds <= 0 || !unique[metricLabelSetKey(row.Metric)] {
						continue
					}
					lastSampleAt[metricLabelSetKey(row.Metric)] = time.Unix(int64(seconds), int64((seconds-float64(int64(seconds)))*1e9)).UTC().Format(time.RFC3339)
				}
			}
		}
	}
	seen := make(map[catalogMetric]struct{}, len(rows))
	items := make([]catalogMetric, 0, len(rows))
	for _, labels := range rows {
		item := catalogMetric{Name: labels["__name__"], Device: labels["device"], Unit: labels["homemonitor_unit"], Kind: labels["homemonitor_kind"]}
		if !metricName.MatchString(item.Name) || !deviceName.MatchString(item.Device) || len(item.Unit) < 1 || len(item.Unit) > 32 || (item.Kind != "gauge" && item.Kind != "counter" && item.Kind != "state") {
			continue
		}
		if _, ok := seen[item]; ok {
			continue
		}
		seen[item] = struct{}{}
		if value, ok := latest[item.Name+"\x00"+item.Device]; ok {
			item.LastValue = &value.value
			item.LastAt = value.at
			item.LastSampleAt = value.at
		} else if sampleAt, ok := lastSampleAt[metricLabelSetKey(labels)]; ok {
			item.LastSampleAt = sampleAt
		}
		items = append(items, item)
		if len(items) >= 2000 {
			break
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Device != items[j].Device {
			return items[i].Device < items[j].Device
		}
		return items[i].Name < items[j].Name
	})
	writeJSON(w, http.StatusOK, map[string]any{"metrics": items, "truncated": len(rows) >= 2000})
}

func uniqueMetricLabelSets(rows []map[string]string) map[string]bool {
	names := make(map[string]map[string]struct{}, len(rows))
	for _, row := range rows {
		key := metricLabelSetKey(row)
		if names[key] == nil {
			names[key] = make(map[string]struct{})
		}
		names[key][row["__name__"]] = struct{}{}
	}
	unique := make(map[string]bool, len(names))
	for key, metricNames := range names {
		unique[key] = len(metricNames) == 1
	}
	return unique
}

func metricLabelSetKey(labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for key := range labels {
		if key != "__name__" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	var key strings.Builder
	for _, label := range keys {
		key.WriteString(strconv.Itoa(len(label)))
		key.WriteByte(':')
		key.WriteString(label)
		key.WriteString(strconv.Itoa(len(labels[label])))
		key.WriteByte(':')
		key.WriteString(labels[label])
	}
	return key.String()
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	data, err := json.Marshal(value)
	if err != nil {
		http.Error(w, "status unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func rawGraphQueries(selector, kind string, step time.Duration) map[string]string {
	if kind == "counter" {
		return map[string]string{"avg": "increase_prometheus(" + selector + "[" + step.String() + "])"}
	}
	if kind == "state" {
		return map[string]string{"avg": "default_rollup(" + selector + ")"}
	}
	return map[string]string{
		"min": "min_over_time(" + selector + "[" + step.String() + "])",
		"avg": "avg_over_time(" + selector + "[" + step.String() + "])",
		"max": "max_over_time(" + selector + "[" + step.String() + "])",
	}
}

func rollupInterval(step time.Duration) string {
	switch {
	case step >= 24*time.Hour:
		return "24h"
	case step >= time.Hour:
		return "1h"
	default:
		return "5m"
	}
}

func rollupMetricName(metric, interval, output string) string {
	return metric + ":" + interval + "_by_device_homemonitor_kind_homemonitor_unit_" + output
}

func aggregatedGraphQueries(selector func(string) string, metric, kind, interval string, step time.Duration) map[string]string {
	window := step.String()
	countSamples := selector(rollupMetricName(metric, interval, "count_samples"))
	rawSamples := selector(metric)
	completeness := "sum_over_time(" + countSamples + "[" + window + "]) - count_over_time(" + rawSamples + "[" + window + "])"
	if kind == "counter" {
		counterDelta := selector(rollupMetricName(metric, interval, "increase_prometheus"))
		return map[string]string{
			"avg":          "sum_over_time(" + counterDelta + "[" + window + "])",
			"coverage":     "count_over_time(" + counterDelta + "[" + window + "])",
			"completeness": completeness,
		}
	}
	minimum := selector(rollupMetricName(metric, interval, "min"))
	maximum := selector(rollupMetricName(metric, interval, "max"))
	sum := selector(rollupMetricName(metric, interval, "sum_samples"))
	count := selector(rollupMetricName(metric, interval, "count_samples"))
	return map[string]string{
		"min":          "min_over_time(" + minimum + "[" + window + "])",
		"avg":          "sum_over_time(" + sum + "[" + window + "]) / sum_over_time(" + count + "[" + window + "])",
		"max":          "max_over_time(" + maximum + "[" + window + "])",
		"coverage":     "count_over_time(" + count + "[" + window + "])",
		"completeness": completeness,
	}
}

func alignRollupRange(from, to time.Time, step time.Duration, interval string) (time.Time, time.Time, time.Duration) {
	bucket := map[string]time.Duration{"5m": 5 * time.Minute, "1h": time.Hour, "24h": 24 * time.Hour}[interval]
	if bucket <= 0 {
		bucket = 5 * time.Minute
	}
	if step < bucket {
		step = bucket
	}
	if rem := step % bucket; rem != 0 {
		step += bucket - rem
	}
	step = step.Round(0)
	width := int64(step)
	startNanos := from.UTC().UnixNano()
	startNanos -= startNanos % width
	start := time.Unix(0, startNanos).UTC()
	span := to.UTC().Sub(start)
	intervals := int64(span / step)
	if span%step != 0 {
		intervals++
	}
	return start, start.Add(time.Duration(intervals) * step), step
}

func alignQueryStart(from, to time.Time, step time.Duration) time.Time {
	start, _, _ := alignRollupRange(from, to, step, "5m")
	return start
}

func hasCompleteRollupCoverage(series map[string]*graphSeries, from, to time.Time, step, bucket time.Duration, kind string) bool {
	if step <= 0 || bucket <= 0 || step%bucket != 0 || to.Before(from) {
		return false
	}
	found := false
	for _, item := range series {
		found = true
		statistics := [][][]json.RawMessage{item.Avg, item.Coverage, item.Completeness}
		if kind != "counter" {
			statistics = append(statistics, item.Min, item.Max)
		}
		for index, stat := range statistics {
			points := make(map[int64]json.RawMessage, len(stat))
			for _, point := range stat {
				if len(point) < 2 {
					continue
				}
				var timestamp float64
				if json.Unmarshal(point[0], &timestamp) == nil {
					points[int64(math.Round(timestamp*float64(time.Second)))] = point[1]
				}
			}
			for at := from; !at.After(to); at = at.Add(step) {
				value, ok := points[at.UnixNano()]
				if !ok || string(value) == "null" {
					return false
				}
				if index == 1 {
					var count float64
					if json.Unmarshal(value, &count) != nil {
						var text string
						if json.Unmarshal(value, &text) != nil {
							return false
						}
						count, _ = strconv.ParseFloat(text, 64)
					}
					if count != float64(step/bucket) {
						return false
					}
				} else if index == 2 {
					var delta float64
					if json.Unmarshal(value, &delta) != nil {
						var text string
						if json.Unmarshal(value, &text) != nil {
							return false
						}
						parsed, err := strconv.ParseFloat(text, 64)
						if err != nil {
							return false
						}
						delta = parsed
					}
					if math.IsNaN(delta) || math.IsInf(delta, 0) || delta != 0 {
						return false
					}
				}
			}
		}
	}
	return found
}

func graphValuesMatchRaw(rollups, raw map[string]*graphSeries, from, to time.Time, step time.Duration, kind string) bool {
	if step <= 0 || len(rollups) == 0 || len(rollups) != len(raw) {
		return false
	}
	statistics := []func(*graphSeries) [][]json.RawMessage{func(item *graphSeries) [][]json.RawMessage { return item.Avg }}
	if kind != "counter" {
		statistics = append([]func(*graphSeries) [][]json.RawMessage{
			func(item *graphSeries) [][]json.RawMessage { return item.Min },
			func(item *graphSeries) [][]json.RawMessage { return item.Max },
		}, statistics...)
	}
	for key, rollup := range rollups {
		original := raw[key]
		if original == nil {
			return false
		}
		for _, values := range statistics {
			rollupPoints := alignGraphPoints(values(rollup), from, to, step)
			rawPoints := alignGraphPoints(values(original), from, to, step)
			for index := range rollupPoints {
				if index >= len(rawPoints) {
					return false
				}
				rolled, rolledOK := graphPointNumber(rollupPoints[index][1])
				source, sourceOK := graphPointNumber(rawPoints[index][1])
				if !rolledOK || !sourceOK ||
					math.IsNaN(rolled) || math.IsInf(rolled, 0) || math.IsNaN(source) || math.IsInf(source, 0) {
					return false
				}
				if math.Abs(rolled-source) > 1e-9*math.Max(1, math.Max(math.Abs(rolled), math.Abs(source))) {
					return false
				}
			}
		}
	}
	return true
}

func rollupSeriesHaveRawSamples(rollups, raw map[string]*graphSeries) bool {
	for key := range rollups {
		item := raw[key]
		if item == nil {
			return false
		}
		hasSample := false
		for _, point := range item.Avg {
			if len(point) < 2 {
				continue
			}
			if _, ok := graphPointNumber(point[1]); ok {
				hasSample = true
				break
			}
		}
		if !hasSample {
			return false
		}
	}
	return len(rollups) > 0
}

func graphPointNumber(value json.RawMessage) (float64, bool) {
	if strings.TrimSpace(string(value)) == "null" {
		return 0, false
	}
	var number float64
	if json.Unmarshal(value, &number) == nil {
		return number, true
	}
	var text string
	if json.Unmarshal(value, &text) != nil {
		return 0, false
	}
	number, err := strconv.ParseFloat(text, 64)
	return number, err == nil
}

func (h Handler) metrics(w http.ResponseWriter, r *http.Request) {
	if h.Store == nil {
		http.Error(w, "storage unavailable", http.StatusServiceUnavailable)
		return
	}
	q := r.URL.Query()
	for key, values := range q {
		if key != "metric" && key != "device" && key != "from" && key != "to" && key != "width" && key != "kind" || len(values) != 1 {
			http.Error(w, "invalid query parameters", http.StatusBadRequest)
			return
		}
	}
	metric, device := q.Get("metric"), q.Get("device")
	kind := q.Get("kind")
	if kind == "" {
		kind = "gauge"
	}
	if kind != "gauge" && kind != "counter" && kind != "state" {
		http.Error(w, "kind must be gauge, counter, or state", http.StatusBadRequest)
		return
	}
	if !metricName.MatchString(metric) || !deviceName.MatchString(device) {
		http.Error(w, "invalid metric or device", http.StatusBadRequest)
		return
	}
	select {
	case h.querySem <- struct{}{}:
		defer func() { <-h.querySem }()
	default:
		http.Error(w, "query capacity reached", http.StatusTooManyRequests)
		return
	}
	from, err := time.Parse(time.RFC3339, q.Get("from"))
	if err != nil {
		http.Error(w, "from must be RFC3339", http.StatusBadRequest)
		return
	}
	to, err := time.Parse(time.RFC3339, q.Get("to"))
	if err != nil {
		http.Error(w, "to must be RFC3339", http.StatusBadRequest)
		return
	}
	now := time.Now()
	if h.Now != nil {
		now = h.Now()
	}
	if to.After(now.Add(5*time.Minute)) || to.Before(from) || to.Sub(from) < 5*time.Second || to.Sub(from) > 366*24*time.Hour {
		http.Error(w, "invalid time range", http.StatusBadRequest)
		return
	}
	width := 1000
	if raw := q.Get("width"); raw != "" {
		width, err = strconv.Atoi(raw)
		if err != nil || width < 2 || width > 1500 {
			http.Error(w, "width must be between 2 and 1500", http.StatusBadRequest)
			return
		}
	}
	rangeNanos := to.Sub(from).Nanoseconds()
	stepDenominator := int64(width-1) * int64(time.Second)
	stepSeconds := (rangeNanos + stepDenominator - 1) / stepDenominator
	step := time.Duration(stepSeconds) * time.Second
	if step < time.Second {
		step = time.Second
	}
	if step > 24*time.Hour {
		step = 24 * time.Hour
	}
	if kind == "counter" {
		if to.Sub(from) < 5*time.Minute {
			http.Error(w, "counter graphs need at least five minutes of data", http.StatusBadRequest)
			return
		}
		if step < 5*time.Minute {
			step = 5 * time.Minute
		}
	}
	queryFrom, queryTo, _ := alignRollupRange(from, to, step, "5m")
	escapedDevice := strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(device)
	selector := func(name string) string {
		return `{__name__="` + name + `",device="` + escapedDevice + `",homemonitor_kind="` + kind + `"}`
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	queries := rawGraphQueries(selector(metric), kind, step)
	if kind != "state" && to.Sub(from) >= 10*time.Minute {
		if step < 5*time.Minute {
			step = 5 * time.Minute
		}
		interval := rollupInterval(step)
		queryFrom, queryTo, step = alignRollupRange(from, to, step, interval)
		queries = aggregatedGraphQueries(selector, metric, kind, interval, step)
	}
	fetch := func(requests map[string]string) (map[string]*graphSeries, error) {
		combined := make(map[string]*graphSeries)
		decodedPoints := 0
		for stat, query := range requests {
			data, err := h.Store.QueryRange(ctx, query, queryFrom.UTC(), queryTo.UTC(), step)
			if err != nil {
				cancel()
				return nil, err
			}
			var matrix queryMatrix
			if err := json.Unmarshal(data, &matrix); err != nil || matrix.Status != "success" {
				cancel()
				return nil, fmt.Errorf("invalid storage response")
			}
			if len(matrix.Data.Result) > 64 {
				return nil, fmt.Errorf("graph series limit exceeded")
			}
			for _, row := range matrix.Data.Result {
				if len(row.Values) > 1502 {
					return nil, fmt.Errorf("graph point limit exceeded")
				}
				decodedPoints += len(row.Values)
				if decodedPoints > 10000 {
					return nil, fmt.Errorf("graph response point limit exceeded")
				}
				labels := make(map[string]string, len(row.Metric))
				for name, value := range row.Metric {
					if name != "__name__" {
						labels[name] = value
					}
				}
				keyBytes, _ := json.Marshal(labels)
				key := string(keyBytes)
				series := combined[key]
				if series == nil {
					if len(combined) >= 64 {
						return nil, fmt.Errorf("graph series limit exceeded")
					}
					series = &graphSeries{Metric: labels}
					combined[key] = series
				}
				switch stat {
				case "min":
					series.Min = row.Values
				case "avg":
					series.Avg = row.Values
				case "max":
					series.Max = row.Values
				case "coverage":
					series.Coverage = row.Values
				case "completeness":
					series.Completeness = row.Values
				}
			}
		}
		return combined, nil
	}
	combined, err := fetch(queries)
	if err != nil {
		http.Error(w, "storage query failed", http.StatusBadGateway)
		return
	}
	hadRollupResults := kind != "state" && to.Sub(from) >= 10*time.Minute && len(combined) > 0
	if kind != "state" && to.Sub(from) >= 10*time.Minute {
		bucket := map[string]time.Duration{"5m": 5 * time.Minute, "1h": time.Hour, "24h": 24 * time.Hour}[rollupInterval(step)]
		rollupComplete := hasCompleteRollupCoverage(combined, queryFrom, queryTo, step, bucket, kind)
		if rollupComplete {
			raw, rawErr := fetch(rawGraphQueries(selector(metric), kind, step))
			if rawErr != nil {
				http.Error(w, "storage query failed", http.StatusBadGateway)
				return
			}
			if hadRollupResults && !rollupSeriesHaveRawSamples(combined, raw) {
				http.Error(w, "raw samples unavailable to verify retained rollups", http.StatusServiceUnavailable)
				return
			}
			if !graphValuesMatchRaw(combined, raw, queryFrom, queryTo, step, kind) {
				combined = raw
			}
		} else {
			stepSeconds = (rangeNanos + stepDenominator - 1) / stepDenominator
			step = time.Duration(stepSeconds) * time.Second
			if step < time.Second {
				step = time.Second
			}
			if step > 24*time.Hour {
				step = 24 * time.Hour
			}
			if kind == "counter" && step < 5*time.Minute {
				step = 5 * time.Minute
			}
			queryFrom, queryTo, step = alignRollupRange(from, to, step, "5m")
			combined, err = fetch(rawGraphQueries(selector(metric), kind, step))
			if err != nil {
				http.Error(w, "storage query failed", http.StatusBadGateway)
				return
			}
			if len(combined) == 0 && hadRollupResults {
				http.Error(w, "raw samples unavailable to verify retained rollups", http.StatusServiceUnavailable)
				return
			}
		}
	}
	for _, item := range combined {
		item.Avg = alignGraphPoints(item.Avg, queryFrom, queryTo, step)
		if kind != "state" {
			item.Min = alignGraphPoints(item.Min, queryFrom, queryTo, step)
			item.Max = alignGraphPoints(item.Max, queryFrom, queryTo, step)
		}
	}
	keys := make([]string, 0, len(combined))
	for key := range combined {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	output := graphResponse{Status: "success", Data: graphData{ResultType: "homemonitor", Result: make([]graphSeries, 0, len(keys))}}
	for _, key := range keys {
		output.Data.Result = append(output.Data.Result, *combined[key])
	}
	body, err := json.Marshal(output)
	if err != nil || len(body) > 8<<20 {
		http.Error(w, "graph response exceeds limit", http.StatusRequestEntityTooLarge)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(body)
}

func alignGraphPoints(points [][]json.RawMessage, start, end time.Time, step time.Duration) [][]json.RawMessage {
	if step <= 0 {
		return points
	}
	byTime := make(map[int64]json.RawMessage, len(points))
	for _, point := range points {
		if len(point) < 2 {
			continue
		}
		var timestamp float64
		if json.Unmarshal(point[0], &timestamp) != nil {
			continue
		}
		byTime[int64(math.Round(timestamp*float64(time.Second)))] = point[1]
	}
	out := make([][]json.RawMessage, 0, int(end.Sub(start)/step)+1)
	for at := start; !at.After(end); at = at.Add(step) {
		timestamp, _ := json.Marshal(float64(at.UnixNano()) / float64(time.Second))
		value, ok := byTime[at.UnixNano()]
		if !ok {
			value = json.RawMessage("null")
		}
		out = append(out, []json.RawMessage{timestamp, value})
	}
	return out
}

type queryMatrix struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Metric map[string]string   `json:"metric"`
			Values [][]json.RawMessage `json:"values"`
		} `json:"result"`
	} `json:"data"`
}
type graphSeries struct {
	Metric       map[string]string   `json:"metric"`
	Min          [][]json.RawMessage `json:"min"`
	Avg          [][]json.RawMessage `json:"avg"`
	Max          [][]json.RawMessage `json:"max"`
	Coverage     [][]json.RawMessage `json:"-"`
	Completeness [][]json.RawMessage `json:"-"`
}
type graphData struct {
	ResultType string        `json:"resultType"`
	Result     []graphSeries `json:"result"`
}
type graphResponse struct {
	Status string    `json:"status"`
	Data   graphData `json:"data"`
}

func SecureHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'")
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func LoopbackAddress(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("listen address must include host and port")
	}
	if !validPort(port) {
		return fmt.Errorf("listen port must be between 1 and 65535")
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("listen address must be loopback")
	}
	return nil
}

func ValidateStorageURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("storage URL must be a plain local HTTP origin")
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		return fmt.Errorf("storage URL must include a port")
	}
	if !validPort(port) {
		return fmt.Errorf("storage URL port must be between 1 and 65535")
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("storage URL must point to loopback")
	}
	return nil
}

func validPort(raw string) bool {
	n, err := strconv.Atoi(raw)
	return err == nil && n > 0 && n <= 65535
}
