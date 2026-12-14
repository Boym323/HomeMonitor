package victoria

import (
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Boym323/HomeMonitor/internal/series"
)

func TestWriteUsesImportEndpointAndEscapesLabels(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/import/prometheus" || r.Method != "POST" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		got := string(body)
		if !strings.Contains(got, `test_metric{device="a\"b",homemonitor_kind="gauge",homemonitor_unit="count",site="synthetic"} 3.5 `) {
			t.Errorf("unexpected exposition %q", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	client := Client{BaseURL: server.URL}
	if err := client.Write(context.Background(), []Sample{{Metric: "test_metric", Unit: "count", Kind: series.Gauge, Labels: map[string]string{"site": "synthetic", "device": "a\"b"}, Value: 3.5, Time: time.Unix(1, 0)}}); err != nil {
		t.Fatal(err)
	}
}

func TestWriteRejectsInvalidMetricAndValue(t *testing.T) {
	for _, s := range []Sample{{Metric: "bad metric", Value: 1}, {Metric: "valid_metric", Value: math.NaN()}} {
		if err := (Client{BaseURL: "http://127.0.0.1"}).Write(context.Background(), []Sample{s}); err == nil {
			t.Fatal("expected validation error")
		}
	}
}

func TestWriteRejectsReservedKindLabel(t *testing.T) {
	for _, reserved := range []string{"homemonitor_kind", "homemonitor_unit"} {
		s := Sample{Metric: "valid_metric", Unit: "count", Kind: series.Gauge, Labels: map[string]string{reserved: "counter"}, Value: 1, Time: time.Now()}
		if err := (Client{BaseURL: "http://127.0.0.1"}).Write(context.Background(), []Sample{s}); err == nil {
			t.Errorf("expected reserved label rejection for %s", reserved)
		}
	}
}

func TestQueryRangeRejectsUnboundedRequests(t *testing.T) {
	c := Client{BaseURL: "http://127.0.0.1"}
	now := time.Now()
	if _, err := c.QueryRange(context.Background(), "up", now, now.Add(368*24*time.Hour), time.Second); err == nil {
		t.Fatal("expected excessive range error")
	}
}

func TestSeriesUsesBoundedHomemonitorSelector(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/series" || r.URL.Query().Get("match[]") != `{homemonitor_unit!=""}` {
			t.Errorf("unexpected series request: %s", r.URL.String())
		}
		_, _ = io.WriteString(w, `{"status":"success","data":[{"__name__":"test_metric","device":"synthetic","homemonitor_unit":"count","homemonitor_kind":"gauge","secret":"hidden"}]}`)
	}))
	defer server.Close()
	rows, err := (Client{BaseURL: server.URL}).Series(context.Background(), time.Now().Add(-time.Hour), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0]["secret"] != "hidden" {
		t.Fatalf("unexpected rows: %#v", rows)
	}
}

func TestLastSampleTimesUsesFixedBoundedQuery(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query" || r.URL.Query().Get("query") != `tlast_over_time({homemonitor_unit!=""}[366d])` || r.URL.Query().Get("time") == "" {
			t.Errorf("unexpected last-sample-time query: %s", r.URL.String())
		}
		_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"device":"synthetic","collector":"test","homemonitor_unit":"count","homemonitor_kind":"gauge"},"value":[1797258830,"1797256800"]}]}}`)
	}))
	defer server.Close()
	data, err := (Client{BaseURL: server.URL}).LastSampleTimes(context.Background(), time.Unix(1797258830, 0))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"1797256800"`) {
		t.Fatalf("unexpected result %s", data)
	}
}
