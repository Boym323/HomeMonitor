package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestAggregationPreservesIdentityLabelsForAPISelectors(t *testing.T) {
	data, err := os.ReadFile("../../deploy/aggregation.yaml.example")
	if err != nil {
		t.Fatal(err)
	}
	var rules []struct {
		By []string `yaml:"by"`
	}
	if err := yaml.Unmarshal(data, &rules); err != nil {
		t.Fatal(err)
	}
	if len(rules) != 6 {
		t.Fatalf("got %d aggregation rules, want 6", len(rules))
	}
	for i, rule := range rules {
		if want := []string{"device", "homemonitor_kind", "homemonitor_unit"}; !reflect.DeepEqual(rule.By, want) {
			t.Errorf("aggregation rule %d groups by %v; want identity labels %v", i+1, rule.By, want)
		}
	}
}

func TestRollupMetricNameIncludesConfiguredIdentityLabels(t *testing.T) {
	if got, want := rollupMetricName("temperature_celsius", "5m", "min"), "temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_min"; got != want {
		t.Fatalf("unexpected grouped rollup name: got %q want %q", got, want)
	}
}

type fakeQuery struct {
	mu             sync.Mutex
	query          string
	queries        []string
	from, to       time.Time
	step           time.Duration
	calls          int
	emptyResponses int
}

type coverageQuery struct {
	mu      sync.Mutex
	queries []string
}

type catalogQuery struct {
	rows  []map[string]string
	stale bool
}

func (c catalogQuery) QueryRange(context.Context, string, time.Time, time.Time, time.Duration) ([]byte, error) {
	return []byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`), nil
}
func (c catalogQuery) Series(context.Context, time.Time, time.Time) ([]map[string]string, error) {
	return c.rows, nil
}
func (c catalogQuery) CurrentSamples(context.Context, time.Time) ([]byte, error) {
	if c.stale {
		return []byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`), nil
	}
	return []byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"temperature_celsius","device":"room-1"},"value":[1790000000,"21.5"]}]}}`), nil
}
func (c catalogQuery) LastSampleTimes(context.Context, time.Time) ([]byte, error) {
	return []byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"device":"room-1","collector":"http_json","homemonitor_unit":"celsius","homemonitor_kind":"gauge","community":"private-label"},"value":[1790000000,"1789990000"]}]}}`), nil
}

func TestCatalogReturnsOnlyValidatedMetricMetadata(t *testing.T) {
	h := Handler{Store: catalogQuery{rows: []map[string]string{
		{"__name__": "temperature_celsius", "device": "room-1", "collector": "http_json", "homemonitor_unit": "celsius", "homemonitor_kind": "gauge", "community": "must-not-leak"},
		{"__name__": "bad metric", "device": "room-1", "collector": "http_json", "homemonitor_unit": "celsius", "homemonitor_kind": "gauge"},
		{"__name__": "temperature_celsius", "device": "room-1", "collector": "http_json", "homemonitor_unit": "celsius", "homemonitor_kind": "gauge"},
		{"__name__": "temperature_celsius", "device": "room-1", "collector": "http_json", "homemonitor_unit": "celsius", "homemonitor_kind": "unknown"},
	}}}
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/catalog", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("catalog failed: %d %s", w.Code, w.Body.String())
	}
	if strings.Contains(w.Body.String(), "must-not-leak") || strings.Contains(w.Body.String(), "community") {
		t.Fatalf("unexpected labels leaked: %s", w.Body.String())
	}
	var got struct {
		Metrics []catalogMetric `json:"metrics"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Metrics) != 1 || got.Metrics[0].Name != "temperature_celsius" || got.Metrics[0].LastValue == nil || *got.Metrics[0].LastValue != 21.5 || got.Metrics[0].LastAt == "" {
		t.Fatalf("unexpected catalog: %+v", got.Metrics)
	}
}

func TestCatalogExposesLastObservedTimeForStaleMetricWithoutLeakingLabels(t *testing.T) {
	h := Handler{Store: catalogQuery{stale: true, rows: []map[string]string{{
		"__name__": "temperature_celsius", "device": "room-1", "collector": "http_json", "homemonitor_unit": "celsius", "homemonitor_kind": "gauge", "community": "private-label",
	}}}}
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/catalog", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("catalog failed: %d %s", w.Code, w.Body.String())
	}
	var got struct {
		Metrics []catalogMetric `json:"metrics"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Metrics) != 1 || got.Metrics[0].LastValue != nil || got.Metrics[0].LastSampleAt != "2026-09-21T11:26:40Z" {
		t.Fatalf("unexpected stale metric entry: %+v", got.Metrics)
	}
	if strings.Contains(w.Body.String(), "private-label") {
		t.Fatalf("private labels leaked: %s", w.Body.String())
	}
}

func TestCatalogRejectsQueryParameters(t *testing.T) {
	h := Handler{Store: catalogQuery{}}
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/catalog?selector=up", nil))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("got %d, want 400", w.Code)
	}
}

type fakeAdmin struct {
	calls   int
	version string
	saveErr error
}

func (a *fakeAdmin) ReadConfig(context.Context) ([]byte, error) {
	return []byte("collectors: []\n"), nil
}
func (a *fakeAdmin) ValidateConfig(context.Context, []byte) error { a.calls++; return nil }
func (a *fakeAdmin) SaveConfig(_ context.Context, _ []byte, version string) error {
	a.calls++
	a.version = version
	return a.saveErr
}
func (a *fakeAdmin) TestConfig(context.Context, []byte, string) error { a.calls++; return nil }

func testAdminToken() string { return strings.Repeat("1", 32) }

func TestAdminConfigurationRequiresBearerAndCSRFChecks(t *testing.T) {
	service := &fakeAdmin{}
	handler := Handler{Admin: service, AdminToken: testAdminToken()}.Routes()
	body := `{"yaml":"collectors: []"}`

	unauthorized := httptest.NewRequest(http.MethodPost, "/api/v1/admin/config/validate", strings.NewReader(body))
	unauthorized.Header.Set("Content-Type", "application/json")
	unauthorized.Header.Set("Origin", "http://example.test")
	unauthorized.Header.Set("X-HomeMonitor-Request", "1")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, unauthorized)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated mutation returned %d", w.Code)
	}

	csrf := httptest.NewRequest(http.MethodPost, "/api/v1/admin/config/validate", strings.NewReader(body))
	csrf.Header.Set("Content-Type", "application/json")
	csrf.Header.Set("Authorization", "Bearer "+testAdminToken())
	csrf.Header.Set("X-HomeMonitor-Request", "1")
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, csrf)
	if w.Code != http.StatusForbidden {
		t.Fatalf("mutation without matching Origin returned %d", w.Code)
	}

	valid := httptest.NewRequest(http.MethodPost, "/api/v1/admin/config/validate", strings.NewReader(body))
	valid.Host = "example.test"
	valid.Header.Set("Content-Type", "application/json")
	valid.Header.Set("Authorization", "Bearer "+testAdminToken())
	valid.Header.Set("Origin", "http://example.test")
	valid.Header.Set("X-HomeMonitor-Request", "1")
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, valid)
	if w.Code != http.StatusOK || service.calls != 1 || !strings.Contains(w.Body.String(), `"validated"`) {
		t.Fatalf("authorized validation failed: status=%d calls=%d body=%s", w.Code, service.calls, w.Body.String())
	}
}

func TestAdminConfigurationRejectsTrailingJSON(t *testing.T) {
	handler := Handler{Admin: &fakeAdmin{}, AdminToken: testAdminToken()}.Routes()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/admin/config/validate", strings.NewReader(`{"yaml":"collectors: []"} {}`))
	request.Host = "example.test"
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+testAdminToken())
	request.Header.Set("Origin", "http://example.test")
	request.Header.Set("X-HomeMonitor-Request", "1")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, request)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("trailing JSON returned %d", w.Code)
	}
}

func TestAdminSaveRequiresVersionAndReportsConcurrentChange(t *testing.T) {
	service := &fakeAdmin{saveErr: ErrConfigConflict}
	handler := Handler{Admin: service, AdminToken: testAdminToken()}.Routes()
	body := `{"yaml":"collectors: []","version":"` + strings.Repeat("a", 64) + `"}`
	request := httptest.NewRequest(http.MethodPut, "/api/v1/admin/config", strings.NewReader(body))
	request.Host = "example.test"
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+testAdminToken())
	request.Header.Set("Origin", "http://example.test")
	request.Header.Set("X-HomeMonitor-Request", "1")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, request)
	if w.Code != http.StatusConflict || service.version != strings.Repeat("a", 64) {
		t.Fatalf("stale config save status=%d version=%q body=%s", w.Code, service.version, w.Body.String())
	}
}

func (f *coverageQuery) QueryRange(_ context.Context, q string, from, to time.Time, step time.Duration) ([]byte, error) {
	f.mu.Lock()
	f.queries = append(f.queries, q)
	f.mu.Unlock()
	values := [][]any{{float64(to.Unix()), "7"}}
	if strings.Contains(q, `__name__="temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_`) {
		values = [][]any{{float64(to.Add(-5 * time.Minute).Unix()), "5"}}
	}
	data, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{map[string]any{"metric": map[string]string{"device": "dev-1", "homemonitor_kind": "gauge"}, "values": values}}}})
	return data, nil
}

func TestMetricsDoesNotTrustPartialRollupCoverage(t *testing.T) {
	store := &coverageQuery{}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	h := Handler{Store: store, Now: func() time.Time { return now }}
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=temperature_celsius&device=dev-1&from="+now.Add(-time.Hour).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339)+"&width=20", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("request failed: %d %s", w.Code, w.Body.String())
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	for _, q := range store.queries {
		if strings.HasPrefix(q, `min_over_time({__name__="temperature_celsius",`) {
			return
		}
	}
	t.Fatalf("partially populated rollup hid raw samples; queries=%v", store.queries)
}

func TestRollupCoverageRequiresEverySourceBucketAndStatistic(t *testing.T) {
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	point := func(at time.Time, value string) []json.RawMessage {
		stamp, _ := json.Marshal(float64(at.Unix()))
		encodedValue, _ := json.Marshal(value)
		return []json.RawMessage{stamp, encodedValue}
	}
	complete := &graphSeries{
		Avg:          [][]json.RawMessage{point(start, "10")},
		Min:          [][]json.RawMessage{point(start, "8")},
		Max:          [][]json.RawMessage{point(start, "12")},
		Coverage:     [][]json.RawMessage{point(start, "2")},
		Completeness: [][]json.RawMessage{point(start, "0")},
	}
	if !hasCompleteRollupCoverage(map[string]*graphSeries{"series": complete}, start, start, time.Hour, 30*time.Minute, "gauge") {
		t.Fatal("complete two-bucket rollup was rejected")
	}
	complete.Coverage[0][1] = json.RawMessage("1")
	if hasCompleteRollupCoverage(map[string]*graphSeries{"series": complete}, start, start, time.Hour, 30*time.Minute, "gauge") {
		t.Fatal("one source bucket was accepted as a complete one-hour rollup")
	}
	complete.Coverage[0][1] = json.RawMessage("2")
	complete.Completeness[0][1] = json.RawMessage(`"1"`)
	if hasCompleteRollupCoverage(map[string]*graphSeries{"series": complete}, start, start, time.Hour, 30*time.Minute, "gauge") {
		t.Fatal("mismatched raw and aggregate sample counts were accepted")
	}
	complete.Completeness[0][1] = json.RawMessage(`"not-a-number"`)
	if hasCompleteRollupCoverage(map[string]*graphSeries{"series": complete}, start, start, time.Hour, 30*time.Minute, "gauge") {
		t.Fatal("malformed sample-count comparison was accepted")
	}
	complete.Completeness[0][1] = json.RawMessage(`"0"`)
	complete.Max = nil
	if hasCompleteRollupCoverage(map[string]*graphSeries{"series": complete}, start, start, time.Hour, 30*time.Minute, "gauge") {
		t.Fatal("rollup missing max statistic was accepted")
	}
}

type partialSourceBucketQuery struct{ rawFallback bool }

func (q *partialSourceBucketQuery) QueryRange(_ context.Context, query string, from, to time.Time, step time.Duration) ([]byte, error) {
	if strings.HasPrefix(query, "min_over_time({__name__=\"temperature_celsius\",") {
		q.rawFallback = true
	}
	value := "7"
	if strings.HasPrefix(query, "count_over_time(") {
		value = "1" // only one hourly source bucket in a wider output window
	}
	points := make([][]any, 0)
	for at := from; !at.After(to); at = at.Add(step) {
		points = append(points, []any{float64(at.Unix()), value})
	}
	body, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{map[string]any{"metric": map[string]string{"device": "dev-1", "homemonitor_kind": "gauge"}, "values": points}}}})
	return body, nil
}

func TestMetricsFallsBackWhenWideRollupHasOnlyOneSourceBucket(t *testing.T) {
	store := &partialSourceBucketQuery{}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	h := Handler{Store: store, Now: func() time.Time { return now }}
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=temperature_celsius&device=dev-1&from="+now.Add(-4*time.Hour).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339)+"&width=2", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK || !store.rawFallback {
		t.Fatalf("partial hourly source coverage was accepted: status=%d rawFallback=%v body=%s", w.Code, store.rawFallback, w.Body.String())
	}
}

type numericallyIncorrectRollupQuery struct {
	queries []string
}

func (q *numericallyIncorrectRollupQuery) QueryRange(_ context.Context, query string, from, to time.Time, step time.Duration) ([]byte, error) {
	q.queries = append(q.queries, query)
	value := "0"
	switch {
	case strings.Contains(query, " - count_over_time("):
		value = "0"
	case strings.HasPrefix(query, "count_over_time("):
		value = "1"
	case strings.Contains(query, `__name__="temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_min"`):
		value = "4"
	case strings.Contains(query, `__name__="temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_max"`):
		value = "6"
	case strings.Contains(query, `__name__="temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_sum_samples"`):
		value = "5"
	case strings.HasPrefix(query, "min_over_time({__name__=\"temperature_celsius\""):
		value = "1"
	case strings.HasPrefix(query, "avg_over_time({__name__=\"temperature_celsius\""):
		value = "3"
	case strings.HasPrefix(query, "max_over_time({__name__=\"temperature_celsius\""):
		value = "5"
	}
	points := make([][]any, 0, int(to.Sub(from)/step)+1)
	for at := from; !at.After(to); at = at.Add(step) {
		points = append(points, []any{float64(at.Unix()), value})
	}
	body, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{map[string]any{"metric": map[string]string{"device": "dev-1", "homemonitor_kind": "gauge"}, "values": points}}}})
	return body, nil
}

func TestMetricsUsesRawValuesWhenCompleteRollupsAreNumericallyWrong(t *testing.T) {
	store := &numericallyIncorrectRollupQuery{}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	h := Handler{Store: store, Now: func() time.Time { return now }}
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=temperature_celsius&device=dev-1&from="+now.Add(-time.Hour).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339)+"&width=20", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("request failed: %d %s", w.Code, w.Body.String())
	}
	var response graphResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Data.Result) != 1 {
		t.Fatalf("expected one raw series, got %+v", response.Data.Result)
	}
	series := response.Data.Result[0]
	for _, check := range []struct {
		name   string
		points [][]json.RawMessage
		want   float64
	}{{"min", series.Min, 1}, {"avg", series.Avg, 3}, {"max", series.Max, 5}} {
		got, ok := 0.0, false
		if len(check.points) > 0 {
			got, ok = graphPointNumber(check.points[len(check.points)-1][1])
		}
		if !ok || got != check.want {
			t.Errorf("response %s did not use raw fallback: got %v want %v", check.name, check.points, check.want)
		}
	}
	foundRaw := false
	for _, query := range store.queries {
		if strings.HasPrefix(query, "min_over_time({__name__=\"temperature_celsius\"") {
			foundRaw = true
		}
	}
	if !foundRaw {
		t.Fatalf("numeric rollup mismatch did not cause a raw query: %v", store.queries)
	}
}

func TestRollupsRequireRawSamplesForEverySeries(t *testing.T) {
	rollups := map[string]*graphSeries{
		"series": {Avg: [][]json.RawMessage{{json.RawMessage("1767265200"), json.RawMessage(`"999"`)}}},
	}
	raw := map[string]*graphSeries{
		"series": {Avg: [][]json.RawMessage{{json.RawMessage("1767265200"), json.RawMessage("null")}}},
	}
	if rollupSeriesHaveRawSamples(rollups, raw) {
		t.Fatal("an all-null raw series was accepted as sufficient to verify a retained rollup")
	}
	raw["series"].Avg[0][1] = json.RawMessage(`"7"`)
	if !rollupSeriesHaveRawSamples(rollups, raw) {
		t.Fatal("a raw series with a numeric value was rejected")
	}
}

type missingInteriorRollupQuery struct{ rawFallback bool }

func (q *missingInteriorRollupQuery) QueryRange(_ context.Context, query string, from, to time.Time, step time.Duration) ([]byte, error) {
	if strings.HasPrefix(query, "min_over_time({__name__=\"temperature_celsius\",") {
		q.rawFallback = true
	}
	name := "temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_sum_samples"
	if strings.HasPrefix(query, "min_over_time") {
		name = "temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_min"
	} else if strings.HasPrefix(query, "max_over_time") {
		name = "temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_max"
	}
	values := make([][]any, 0)
	for i, at := 0, from; !at.After(to); i, at = i+1, at.Add(step) {
		// A future aligned endpoint can make a simple point count look complete
		// even though a closed bucket inside the requested range is missing.
		if i == 1 {
			continue
		}
		values = append(values, []any{float64(at.Unix()), "7"})
	}
	body, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{map[string]any{"metric": map[string]string{"__name__": name, "device": "dev-1", "homemonitor_kind": "gauge"}, "values": values}}}})
	return body, nil
}

func TestMetricsFallsBackWhenInteriorRollupBucketIsMissing(t *testing.T) {
	store := &missingInteriorRollupQuery{}
	now := time.Date(2026, 1, 1, 12, 2, 0, 0, time.UTC)
	h := Handler{Store: store, Now: func() time.Time { return now }}
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=temperature_celsius&device=dev-1&from="+now.Add(-61*time.Minute).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339)+"&width=20", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK || !store.rawFallback {
		t.Fatalf("missing interior bucket was accepted as complete: status=%d rawFallback=%v body=%s", w.Code, store.rawFallback, w.Body.String())
	}
}

type incompleteWindowQuery struct{ rawFallback bool }

func (q *incompleteWindowQuery) QueryRange(_ context.Context, query string, from, to time.Time, step time.Duration) ([]byte, error) {
	if strings.HasPrefix(query, "min_over_time({__name__=\"temperature_celsius\",") {
		q.rawFallback = true
	}
	value := "7"
	if strings.HasPrefix(query, "count_over_time({__name__=\"temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_count_samples\"") {
		value = "1"
	}
	if strings.Contains(query, " - count_over_time(") {
		value = "1" // one raw point was not included in the existing rollup buckets
	}
	points := make([][]any, 0)
	for at := from; !at.After(to); at = at.Add(step) {
		points = append(points, []any{float64(at.Unix()), value})
	}
	body, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{map[string]any{"metric": map[string]string{"device": "dev-1", "homemonitor_kind": "gauge"}, "values": points}}}})
	return body, nil
}

func TestMetricsFallsBackWhenRawSamplesAreMissingFromExistingRollupWindow(t *testing.T) {
	store := &incompleteWindowQuery{}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	h := Handler{Store: store, Now: func() time.Time { return now }}
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=temperature_celsius&device=dev-1&from="+now.Add(-time.Hour).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339)+"&width=20", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK || !store.rawFallback {
		t.Fatalf("incomplete rollup was accepted: status=%d rawFallback=%v body=%s", w.Code, store.rawFallback, w.Body.String())
	}
}

type unavailableRawAfterRollupQuery struct {
	rollupQueries int
	rawFallback   bool
}

func (q *unavailableRawAfterRollupQuery) QueryRange(_ context.Context, query string, from, to time.Time, step time.Duration) ([]byte, error) {
	if strings.Contains(query, `{__name__="temperature_celsius",device=`) {
		q.rawFallback = true
		return []byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`), nil
	}
	q.rollupQueries++
	value := "7"
	if strings.HasPrefix(query, "count_over_time({__name__=\"temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_count_samples\"") {
		value = "1"
	} else if strings.Contains(query, " - count_over_time(") {
		value = "1440" // retained count_samples cannot be compared to expired raw rows
	}
	points := make([][]any, 0)
	for at := from; !at.After(to); at = at.Add(step) {
		points = append(points, []any{float64(at.Unix()), value})
	}
	body, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{map[string]any{"metric": map[string]string{"device": "dev-1", "homemonitor_kind": "gauge"}, "values": points}}}})
	return body, nil
}

func TestMetricsMarksUnverifiableRetainedRollupWhenRawFallbackIsEmpty(t *testing.T) {
	store := &unavailableRawAfterRollupQuery{}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	h := Handler{Store: store, Now: func() time.Time { return now }}
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=temperature_celsius&device=dev-1&from="+now.Add(-time.Hour).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339)+"&width=20", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "raw samples unavailable to verify retained rollups") {
		t.Fatalf("unverifiable retained rollup was not reported explicitly: status=%d body=%s", w.Code, w.Body.String())
	}
	if store.rollupQueries == 0 || !store.rawFallback {
		t.Fatalf("expected rollup inspection followed by raw fallback: %+v", store)
	}
}

type incompleteCounterWindowQuery struct{ rawFallback bool }

func (q *incompleteCounterWindowQuery) QueryRange(_ context.Context, query string, from, to time.Time, step time.Duration) ([]byte, error) {
	if strings.HasPrefix(query, "increase_prometheus({__name__=\"network_bytes_total\",") {
		q.rawFallback = true
	}
	value := "7"
	if strings.HasPrefix(query, "count_over_time({__name__=\"network_bytes_total:5m_by_device_homemonitor_kind_homemonitor_unit_increase_prometheus\"") {
		value = "1"
	}
	if strings.Contains(query, " - count_over_time(") {
		value = "1" // raw counter includes a late sample omitted from increase_prometheus
	}
	points := make([][]any, 0)
	for at := from; !at.After(to); at = at.Add(step) {
		points = append(points, []any{float64(at.Unix()), value})
	}
	body, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{map[string]any{"metric": map[string]string{"device": "router", "homemonitor_kind": "counter"}, "values": points}}}})
	return body, nil
}

func TestCounterGraphFallsBackWhenRawSamplesAreMissingFromIncreaseRollup(t *testing.T) {
	store := &incompleteCounterWindowQuery{}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	h := Handler{Store: store, Now: func() time.Time { return now }}
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=network_bytes_total&device=router&kind=counter&from="+now.Add(-time.Hour).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339)+"&width=20", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK || !store.rawFallback {
		t.Fatalf("incomplete counter rollup was accepted: status=%d rawFallback=%v body=%s", w.Code, store.rawFallback, w.Body.String())
	}
}

type boundedStepQuery struct{ steps []time.Duration }

func (q *boundedStepQuery) QueryRange(_ context.Context, _ string, _, _ time.Time, step time.Duration) ([]byte, error) {
	q.steps = append(q.steps, step)
	if step > 24*time.Hour {
		return nil, errors.New("adapter rejects steps greater than 24h")
	}
	return []byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`), nil
}

func TestMetricsKeepsWideRangeStepsWithinStorageLimit(t *testing.T) {
	now := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	for _, duration := range []time.Duration{48 * time.Hour, 366 * 24 * time.Hour} {
		store := &boundedStepQuery{}
		h := Handler{Store: store, Now: func() time.Time { return now }}
		from := now.Add(-duration)
		r := httptest.NewRequest("GET", "/api/v1/metrics?metric=temperature_celsius&device=dev-1&from="+from.Format(time.RFC3339)+"&to="+now.Format(time.RFC3339)+"&width=2", nil)
		w := httptest.NewRecorder()
		h.Routes().ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("range %s failed: status=%d body=%s", duration, w.Code, w.Body.String())
		}
		if len(store.steps) == 0 {
			t.Fatalf("range %s did not query storage", duration)
		}
		for _, step := range store.steps {
			if step > 24*time.Hour {
				t.Fatalf("range %s used unsupported storage step %s", duration, step)
			}
		}
	}
}

type splitRollupQuery struct{}

func (splitRollupQuery) QueryRange(_ context.Context, q string, from, to time.Time, step time.Duration) ([]byte, error) {
	name, value := "temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_sum_samples", "5"
	switch {
	case strings.HasPrefix(q, "min_over_time"):
		name, value = "temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_min", "2"
	case strings.HasPrefix(q, "max_over_time"):
		name, value = "temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_max", "8"
	}
	points := make([][]any, 0)
	for i, at := 0, from; !at.After(to); i, at = i+1, at.Add(step) {
		if i == 2 {
			continue
		}
		points = append(points, []any{float64(at.Unix()), value})
	}
	body, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{map[string]any{"metric": map[string]string{"__name__": name, "device": "dev-1", "homemonitor_kind": "gauge", "sensor": "indoor"}, "values": points}}}})
	return body, nil
}

func TestMetricsUnifiesRollupStatsAndEmitsMissingSlots(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	h := Handler{Store: splitRollupQuery{}, Now: func() time.Time { return now }}
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=temperature_celsius&device=dev-1&from="+now.Add(-time.Hour).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339)+"&width=20", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("request failed: %d %s", w.Code, w.Body.String())
	}
	var response graphResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Data.Result) != 1 {
		t.Fatalf("rollup stats were split into separate series: %+v", response.Data.Result)
	}
	got := response.Data.Result[0]
	if len(got.Min) == 0 || len(got.Avg) == 0 || len(got.Max) == 0 {
		t.Fatalf("statistics were not attached to the same series: %+v", got)
	}
	if len(got.Avg) != len(got.Min) || len(got.Avg) != len(got.Max) {
		t.Fatalf("series timestamps are not aligned: avg=%d min=%d max=%d", len(got.Avg), len(got.Min), len(got.Max))
	}
	if len(got.Avg) < 10 {
		t.Fatalf("expected regular timestamp grid, got %d slots", len(got.Avg))
	}
	if string(got.Avg[2][1]) != "null" {
		t.Fatalf("missing observation should remain a gap, got %s", got.Avg[2][1])
	}
}

type concurrencyQuery struct{ active, peak atomic.Int32 }

func (f *concurrencyQuery) QueryRange(_ context.Context, _ string, from, to time.Time, _ time.Duration) ([]byte, error) {
	n := f.active.Add(1)
	for {
		p := f.peak.Load()
		if n <= p || f.peak.CompareAndSwap(p, n) {
			break
		}
	}
	defer f.active.Add(-1)
	time.Sleep(10 * time.Millisecond)
	b, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{map[string]any{"metric": map[string]string{"device": "dev-1"}, "values": [][]any{{float64(to.Unix()), "1"}}}}}})
	return b, nil
}
func TestMetricsBoundsInFlightStorageResponses(t *testing.T) {
	store := &concurrencyQuery{}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	h := Handler{Store: store, Now: func() time.Time { return now }}
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=temperature_celsius&device=dev-1&from="+now.Add(-time.Hour).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339)+"&width=20", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("request failed: %d %s", w.Code, w.Body.String())
	}
	if got := store.peak.Load(); got > 1 {
		t.Fatalf("storage query fanout exceeded one response buffer: peak=%d", got)
	}
}

func TestRollupQueryWindowsUseUTCAlignedBucketMultiples(t *testing.T) {
	step := 7 * time.Minute
	from := time.Date(2026, 1, 1, 12, 2, 0, 0, time.FixedZone("offset", 2*60*60))
	to := from.Add(3*time.Hour + 2*time.Minute)
	start, end, aligned := alignRollupRange(from, to, step, "5m")
	if aligned%(5*time.Minute) != 0 {
		t.Fatalf("query step %s is not a multiple of the 5m bucket", aligned)
	}
	if start.UnixNano()%int64(aligned) != 0 || end.UnixNano()%int64(aligned) != 0 {
		t.Fatalf("range not UTC epoch aligned: %s to %s step %s", start, end, aligned)
	}
	if start.After(from) || end.Before(to) {
		t.Fatalf("aligned range does not cover request: %s..%s", start, end)
	}
}

func (f *fakeQuery) QueryRange(_ context.Context, q string, from, to time.Time, step time.Duration) ([]byte, error) {
	value := "2"
	if strings.Contains(q, " - count_over_time(") {
		value = "0"
	}
	if strings.HasPrefix(q, "count_over_time(") {
		value = "1"
	}
	if strings.HasPrefix(q, "min_") {
		value = "1"
	}
	if strings.HasPrefix(q, "max_") {
		value = "3"
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.query = q
	f.queries = append(f.queries, q)
	f.from = from
	f.to = to
	f.step = step
	f.calls++
	if f.emptyResponses > 0 {
		f.emptyResponses--
		data, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{}}})
		return data, nil
	}
	points := make([][]any, 0, int(to.Sub(from)/step)+1)
	for at := from; !at.After(to); at = at.Add(step) {
		points = append(points, []any{float64(at.Unix()), value})
	}
	data, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{map[string]any{"metric": map[string]string{"device": "dev-1", "series": "synthetic"}, "values": points}}}})
	return data, nil
}

func (f *fakeQuery) CallCount() int { f.mu.Lock(); defer f.mu.Unlock(); return f.calls }

func TestMetricsBoundsAndBuildsSafeQuery(t *testing.T) {
	store := &fakeQuery{}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	h := Handler{Store: store, Now: func() time.Time { return now }}
	from := now.Add(-24 * time.Hour).Format(time.RFC3339)
	to := now.Format(time.RFC3339)
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=temperature_celsius&device=dev-1&from="+from+"&to="+to+"&width=1500", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK || !strings.Contains(w.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("unexpected response %d %q", w.Code, w.Body.String())
	}
	if store.CallCount() != 8 || store.step != 5*time.Minute {
		t.Fatalf("unexpected query: %+v", store)
	}
	store.mu.Lock()
	queries := append([]string(nil), store.queries...)
	queryFrom, queryTo, queryStep := store.from, store.to, store.step
	store.mu.Unlock()
	if !queryTo.Equal(toTime(t, to)) || queryFrom.After(fromTime(t, from)) || queryTo.Sub(queryFrom)%queryStep != 0 {
		t.Fatalf("query steps are not aligned to the requested end: from=%s to=%s step=%s", queryFrom, queryTo, queryStep)
	}
	for stat, output := range map[string]string{"min_over_time": "min", "sum_over_time": "sum_samples", "max_over_time": "max"} {
		found := false
		for _, query := range queries {
			if strings.HasPrefix(query, stat+"({__name__=\"temperature_celsius:5m_by_device_homemonitor_kind_homemonitor_unit_"+output+"\",device=\"dev-1\",homemonitor_kind=\"gauge\"}[5m0s])") {
				found = true
			}
		}
		if !found {
			t.Errorf("missing bounded %s query: %v", stat, queries)
		}
	}
	var response graphResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Data.Result) != 1 || len(response.Data.Result[0].Min) == 0 || len(response.Data.Result[0].Avg) == 0 || len(response.Data.Result[0].Max) == 0 {
		t.Fatalf("min/avg/max series missing: %+v", response)
	}
	if w.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatal("missing security header")
	}
}

func fromTime(t *testing.T, raw string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}
func toTime(t *testing.T, raw string) time.Time { return fromTime(t, raw) }

func TestMetricsRejectsInvalidAndAmbiguousParameters(t *testing.T) {
	store := &fakeQuery{}
	now := time.Now().UTC()
	h := Handler{Store: store, Now: func() time.Time { return now }}
	base := "metric=up&device=node1&from=" + now.Add(-time.Hour).Format(time.RFC3339) + "&to=" + now.Format(time.RFC3339)
	for _, suffix := range []string{"&query=up", "&metric=other", "&device=x%22%7D", "&width=1501", "&width=2&width=3", "&kind=invalid", "&to=" + now.Add(24*time.Hour).Format(time.RFC3339)} {
		r := httptest.NewRequest("GET", "/api/v1/metrics?"+base+suffix, nil)
		w := httptest.NewRecorder()
		h.Routes().ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for %q, got %d", suffix, w.Code)
		}
	}
	missingDevice := httptest.NewRequest("GET", "/api/v1/metrics?metric=up&from="+now.Add(-time.Hour).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339), nil)
	missingResponse := httptest.NewRecorder()
	h.Routes().ServeHTTP(missingResponse, missingDevice)
	if missingResponse.Code != http.StatusBadRequest {
		t.Fatalf("missing device must be rejected, got %d", missingResponse.Code)
	}
	if store.CallCount() != 0 {
		t.Fatalf("invalid queries reached storage: %d", store.CallCount())
	}
}

func TestStateGraphUsesLastSampleWithoutGaugeRollups(t *testing.T) {
	store := &fakeQuery{}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	h := Handler{Store: store, Now: func() time.Time { return now }}
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=gpsd_fix_mode&device=receiver&kind=state&from="+now.Add(-24*time.Hour).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339), nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("unexpected response %d: %s", w.Code, w.Body.String())
	}
	store.mu.Lock()
	queries := append([]string(nil), store.queries...)
	store.mu.Unlock()
	if len(queries) != 1 || !strings.HasPrefix(queries[0], "default_rollup({__name__=\"gpsd_fix_mode\",device=\"receiver\",homemonitor_kind=\"state\"})") {
		t.Fatalf("state graph must use a single last-value query: %v", queries)
	}
	var response graphResponse
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if len(response.Data.Result) != 1 || len(response.Data.Result[0].Avg) == 0 || len(response.Data.Result[0].Min) != 0 || len(response.Data.Result[0].Max) != 0 {
		t.Fatalf("state graph should contain last values without averages or extrema: %+v", response)
	}
}

func TestCounterGraphUsesResetAwareIncrease(t *testing.T) {
	store := &fakeQuery{}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	h := Handler{Store: store, Now: func() time.Time { return now }}
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=network_bytes_total&device=router&kind=counter&from="+now.Add(-time.Hour).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339), nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK || store.CallCount() != 4 {
		t.Fatalf("unexpected counter response %d (%d queries): %q", w.Code, store.CallCount(), w.Body.String())
	}
	store.mu.Lock()
	queries := append([]string(nil), store.queries...)
	store.mu.Unlock()
	foundCounterDelta := false
	foundSampleCompleteness := false
	for _, query := range queries {
		if strings.HasPrefix(query, "sum_over_time({__name__=\"network_bytes_total:5m_by_device_homemonitor_kind_homemonitor_unit_increase_prometheus\",device=\"router\",homemonitor_kind=\"counter\"}[5m0s])") {
			foundCounterDelta = true
		}
		if strings.Contains(query, `network_bytes_total:5m_by_device_homemonitor_kind_homemonitor_unit_count_samples`) && strings.Contains(query, `count_over_time({__name__="network_bytes_total"`) {
			foundSampleCompleteness = true
		}
	}
	if !foundCounterDelta {
		t.Fatalf("counter query does not use reset-aware bucket deltas: %q", queries)
	}
	if !foundSampleCompleteness {
		t.Fatalf("counter query does not compare raw and aggregated sample counts: %q", queries)
	}
}

func TestCounterGraphRequiresFiveMinutes(t *testing.T) {
	store := &fakeQuery{}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	h := Handler{Store: store, Now: func() time.Time { return now }}
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=network_bytes_total&device=router&kind=counter&from="+now.Add(-time.Minute).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339), nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest || store.CallCount() != 0 {
		t.Fatalf("short counter range should be rejected before storage: %d, queries=%d", w.Code, store.CallCount())
	}
}

func TestAdaptiveRollupIntervalSelection(t *testing.T) {
	for _, test := range []struct {
		step time.Duration
		want string
	}{
		{step: 5 * time.Minute, want: "5m"},
		{step: time.Hour, want: "1h"},
		{step: 23 * time.Hour, want: "1h"},
		{step: 24 * time.Hour, want: "24h"},
	} {
		if got := rollupInterval(test.step); got != test.want {
			t.Errorf("rollupInterval(%s)=%q, want %q", test.step, got, test.want)
		}
	}
	queries := aggregatedGraphQueries(func(name string) string { return `{__name__="` + name + `"}` }, "network_bytes_total", "counter", "24h", 24*time.Hour)
	if got := queries["avg"]; !strings.Contains(got, `network_bytes_total:24h_by_device_homemonitor_kind_homemonitor_unit_increase_prometheus`) {
		t.Fatalf("24-hour counter query does not use the daily aggregate: %s", got)
	}
}

func TestMetricsFallsBackWhenPrecomputedBucketsAreAbsent(t *testing.T) {
	store := &fakeQuery{emptyResponses: 4}
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	h := Handler{Store: store, Now: func() time.Time { return now }}
	r := httptest.NewRequest("GET", "/api/v1/metrics?metric=temperature_celsius&device=dev-1&from="+now.Add(-time.Hour).Format(time.RFC3339)+"&to="+now.Format(time.RFC3339)+"&width=20", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK || store.CallCount() != 8 {
		t.Fatalf("missing-rollup fallback failed: status=%d calls=%d %q", w.Code, store.CallCount(), w.Body.String())
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	foundRaw := false
	for _, query := range store.queries {
		if strings.HasPrefix(query, "min_over_time({__name__=\"temperature_celsius\"") {
			foundRaw = true
		}
	}
	if !foundRaw {
		t.Fatalf("did not issue raw gauge fallback: %v", store.queries)
	}
}

func TestNetworkEndpointsStayLoopback(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:8080", "[::1]:8080", "localhost:8080"} {
		if err := LoopbackAddress(addr); err != nil {
			t.Errorf("rejected %s: %v", addr, err)
		}
	}
	for _, addr := range []string{"0.0.0.0:8080", "192.0.2.1:8080", "127.0.0.1:", "127.0.0.1:abc", "bad"} {
		if err := LoopbackAddress(addr); err == nil {
			t.Errorf("accepted %s", addr)
		}
	}
	for _, raw := range []string{"http://127.0.0.1:8428", "http://[::1]:8428"} {
		if err := ValidateStorageURL(raw); err != nil {
			t.Errorf("rejected %s: %v", raw, err)
		}
	}
	for _, raw := range []string{"http://example.invalid:8428", "http://user@127.0.0.1:8428", "http://127.0.0.1:8428/path", "http://127.0.0.1:bad", "https://127.0.0.1:8428"} {
		if err := ValidateStorageURL(raw); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}

func TestStatusReturnsCollectorAndDeviceState(t *testing.T) {
	h := Handler{
		CollectorStatus: func() any { return map[string]any{"synthetic": map[string]any{"running": true, "failures": 2}} },
		DeviceStatus:    func() any { return map[string]any{"synthetic": map[string]string{"state": "degraded"}} },
	}
	r := httptest.NewRequest("GET", "/api/v1/status", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"failures":2`) || !strings.Contains(w.Body.String(), `"state":"degraded"`) {
		t.Fatalf("unexpected status response %d %q", w.Code, w.Body.String())
	}
}

func TestIncidentHistoryBound(t *testing.T) {
	h := Handler{IncidentHistory: func(int) (any, error) { return []string{"ok"}, nil }}
	r := httptest.NewRequest("GET", "/api/v1/incidents?limit=1", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "ok") {
		t.Fatalf("unexpected history response %d %q", w.Code, w.Body.String())
	}
	r = httptest.NewRequest("GET", "/api/v1/incidents?limit=1001", nil)
	w = httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected bounded limit, got %d", w.Code)
	}
}

func TestStatusExposesIncidentJournalFailure(t *testing.T) {
	h := Handler{IncidentJournalError: func() bool { return true }}
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/status", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"incident_journal_error":true`) {
		t.Fatalf("journal failure missing from status: %d %s", w.Code, w.Body.String())
	}
}

func TestStatusExposesMetricQueueHealth(t *testing.T) {
	h := Handler{MetricQueueStatus: func() any {
		return map[string]any{"pending_batches": 2, "pending_bytes": 128, "last_delivery_error": true}
	}}
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/status", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"metric_queue":{"last_delivery_error":true,"pending_batches":2,"pending_bytes":128}`) {
		t.Fatalf("queue health missing from status: %d %s", w.Code, w.Body.String())
	}
}

type statusProviderStub struct {
	status  RuntimeStatus
	err     error
	history any
}

func (s statusProviderStub) RuntimeStatus(context.Context) (RuntimeStatus, error) {
	return s.status, s.err
}

func (s statusProviderStub) IncidentHistory(context.Context, int) (any, error) {
	return s.history, s.err
}

func TestStatusUsesRemoteProviderAndReportsItsFailure(t *testing.T) {
	provider := statusProviderStub{status: RuntimeStatus{
		Collectors: map[string]any{"synthetic": map[string]any{"running": true}},
		Devices:    map[string]any{"fixture": map[string]string{"state": "available"}},
		Incidents:  []string{"open"},
	}}
	h := Handler{StatusProvider: provider}
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/status", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"state":"available"`) || !strings.Contains(w.Body.String(), `"incidents":["open"]`) {
		t.Fatalf("remote status was not returned: %d %q", w.Code, w.Body.String())
	}

	provider.err = errors.New("synthetic unavailable")
	h.StatusProvider = provider
	w = httptest.NewRecorder()
	h.Routes().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/status", nil))
	if w.Code != http.StatusServiceUnavailable || strings.Contains(w.Body.String(), "synthetic unavailable") {
		t.Fatalf("provider failure was not safely reported: %d %q", w.Code, w.Body.String())
	}
}

func TestIncidentHistoryUsesRemoteProvider(t *testing.T) {
	h := Handler{StatusProvider: statusProviderStub{history: []string{"oldest", "newest"}}}
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/incidents?limit=2", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"incidents":["oldest","newest"]`) {
		t.Fatalf("remote incident history was not returned: %d %q", w.Code, w.Body.String())
	}
}

func TestReadinessRequiresVictoriaMetrics(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name  string
		store Querier
		want  int
	}{{"ready", &fakeQuery{}, http.StatusOK}, {"storage unavailable", errorQuery{}, http.StatusServiceUnavailable}, {"no storage", nil, http.StatusServiceUnavailable}} {
		t.Run(tc.name, func(t *testing.T) {
			h := Handler{Store: tc.store, Now: func() time.Time { return now }}
			w := httptest.NewRecorder()
			h.Routes().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/readyz", nil))
			if w.Code != tc.want {
				t.Fatalf("readiness status=%d want %d", w.Code, tc.want)
			}
		})
	}
}

type errorQuery struct{}

func (errorQuery) QueryRange(context.Context, string, time.Time, time.Time, time.Duration) ([]byte, error) {
	return nil, errors.New("synthetic unavailable")
}
