package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeQuery struct {
	mu       sync.Mutex
	query    string
	queries  []string
	from, to time.Time
	step     time.Duration
	calls    int
}

func (f *fakeQuery) QueryRange(_ context.Context, q string, from, to time.Time, step time.Duration) ([]byte, error) {
	value := "2"
	if strings.HasPrefix(q, "min_") {
		value = "1"
	}
	if strings.HasPrefix(q, "max_") {
		value = "3"
	}
	data, _ := json.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{map[string]any{"metric": map[string]string{"device": "dev-1", "series": "synthetic"}, "values": [][]any{{float64(to.Unix()), value}}}}}})
	f.mu.Lock()
	defer f.mu.Unlock()
	f.query = q
	f.queries = append(f.queries, q)
	f.from = from
	f.to = to
	f.step = step
	f.calls++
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
	if store.CallCount() != 3 || store.step < time.Second || store.step > time.Minute {
		t.Fatalf("unexpected query: %+v", store)
	}
	store.mu.Lock()
	queries := append([]string(nil), store.queries...)
	store.mu.Unlock()
	for _, stat := range []string{"min_over_time", "avg_over_time", "max_over_time"} {
		found := false
		for _, query := range queries {
			if strings.HasPrefix(query, stat+"({__name__=\"temperature_celsius\",device=\"dev-1\"}[58s])") {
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

func TestMetricsRejectsInvalidAndAmbiguousParameters(t *testing.T) {
	store := &fakeQuery{}
	now := time.Now().UTC()
	h := Handler{Store: store, Now: func() time.Time { return now }}
	base := "metric=up&device=node1&from=" + now.Add(-time.Hour).Format(time.RFC3339) + "&to=" + now.Format(time.RFC3339)
	for _, suffix := range []string{"&query=up", "&metric=other", "&device=x%22%7D", "&width=1501", "&width=2&width=3", "&to=" + now.Add(24*time.Hour).Format(time.RFC3339)} {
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

func TestStatusReturnsOnlyCollectorState(t *testing.T) {
	h := Handler{CollectorStatus: func() any { return map[string]any{"synthetic": map[string]any{"running": true, "failures": 2}} }}
	r := httptest.NewRequest("GET", "/api/v1/status", nil)
	w := httptest.NewRecorder()
	h.Routes().ServeHTTP(w, r)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"failures":2`) {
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
