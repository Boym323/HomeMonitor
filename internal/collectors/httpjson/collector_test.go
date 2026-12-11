package httpjson

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Boym323/HomeMonitor/internal/series"
)

func TestCollectJSONMetricsAndState(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"occupancy":12,"open":true}}`))
	}))
	defer server.Close()
	c, err := New(map[string]Source{"bath": {URL: server.URL, Fields: []Field{{Name: "test_occupancy", Unit: "persons", Kind: series.Gauge, Path: "data.occupancy"}, {Name: "test_open", Unit: "state", Kind: series.State, Path: "data.open"}}}})
	if err != nil {
		t.Fatal(err)
	}
	c.Now = func() time.Time { return time.Unix(100, 0) }
	samples, err := c.Collect(context.Background(), "bath")
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 2 || samples[0].Value != 12 || samples[1].Value != 1 || samples[0].Labels["device"] != "bath" {
		t.Fatalf("unexpected observations: %+v", samples)
	}
}

func TestCollectHTMLByElementID(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = fmt.Fprint(w, `<!doctype html><div id="pool-count">12&#32;</div><div id="sauna-count"><b>4</b></div>`)
	}))
	defer server.Close()
	c, err := New(map[string]Source{"synthetic-html": {
		Format: "http_html", URL: server.URL,
		Fields: []Field{
			{Name: "pool_occupancy", Unit: "persons", Kind: series.Gauge, Selector: "pool-count"},
			{Name: "sauna_occupancy", Unit: "persons", Kind: series.Gauge, Selector: "sauna-count"},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	c.HTTP = server.Client()
	c.Now = func() time.Time { return time.Unix(100, 0) }
	samples, err := c.Collect(context.Background(), "synthetic-html")
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 2 || samples[0].Value != 12 || samples[1].Value != 4 || samples[0].Labels["collector"] != "http_html" {
		t.Fatalf("unexpected HTML observations: %+v", samples)
	}
}

func TestCollectHTMLRejectsAmbiguousAndNonnumericIDs(t *testing.T) {
	for _, body := range []string{
		`<div id="count">2</div><span id="count">3</span>`,
		`<div id="count">2 persons</div>`,
		`<div>missing</div>`,
	} {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			_, _ = fmt.Fprint(w, body)
		}))
		c, err := New(map[string]Source{"synthetic-html": {
			Format: "http_html", URL: server.URL,
			Fields: []Field{{Name: "occupancy", Unit: "persons", Kind: series.Gauge, Selector: "count"}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		c.HTTP = server.Client()
		if _, err := c.Collect(context.Background(), "synthetic-html"); err == nil {
			t.Errorf("accepted invalid HTML value %q", body)
		}
		server.Close()
	}
}

func TestNewDisablesImplicitEnvironmentProxy(t *testing.T) {
	c, err := New(map[string]Source{"bath": {URL: "http://127.0.0.1:12345", Fields: []Field{{Name: "test_value", Unit: "count", Kind: series.Gauge, Path: "value"}}}})
	if err != nil {
		t.Fatal(err)
	}
	transport, ok := c.HTTP.Transport.(*http.Transport)
	if !ok || transport.Proxy != nil {
		t.Fatal("HTTP JSON transport must not inherit environment proxy settings")
	}
}

func TestCollectHTTPSWithEnvironmentTokenAndArrayPath(t *testing.T) {
	const token = "user@pam!hmtest=synthetic-secret"
	t.Setenv("HOMEMONITOR_TEST_PVE_TOKEN", token)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "PVEAPIToken="+token {
			t.Errorf("unexpected token header %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"data":{"items":[{"value":42}]}}`)
	}))
	defer server.Close()
	c, err := New(map[string]Source{"pve-example": {
		URL: server.URL, TokenEnv: "HOMEMONITOR_TEST_PVE_TOKEN",
		Fields: []Field{{Name: "first_item_value", Unit: "count", Kind: series.Gauge, Path: "data.items.0.value"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	c.HTTP = server.Client()
	samples, err := c.Collect(context.Background(), "pve-example")
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 1 || samples[0].Value != 42 {
		t.Fatalf("unexpected observations: %+v", samples)
	}
}

func TestCollectRejectsMissingTokenWithoutDisclosure(t *testing.T) {
	t.Setenv("HOMEMONITOR_TEST_MISSING_TOKEN", "")
	var requested atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requested.Store(true)
	}))
	defer server.Close()
	c, err := New(map[string]Source{"pve-example": {
		URL: server.URL, TokenEnv: "HOMEMONITOR_TEST_MISSING_TOKEN",
		Fields: []Field{{Name: "value", Unit: "count", Kind: series.Gauge, Path: "value"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Collect(context.Background(), "pve-example"); err == nil || strings.Contains(err.Error(), "synthetic-secret") {
		t.Fatalf("expected a generic missing-token error, got %v", err)
	}
	if requested.Load() {
		t.Fatal("request must not be sent without token")
	}
}

func TestCollectRejectsMissingFieldsAndNonJSON(t *testing.T) {
	for _, handler := range []http.HandlerFunc{
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"other":1}`))
		},
		func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte("<html>no data</html>"))
		},
	} {
		server := httptest.NewServer(handler)
		c, _ := New(map[string]Source{"target": {URL: server.URL, Fields: []Field{{Name: "sample_value", Unit: "count", Kind: series.Gauge, Path: "value"}}}})
		if _, err := c.Collect(context.Background(), "target"); err == nil {
			t.Fatal("expected source validation error")
		}
		server.Close()
	}
}

func TestCollectRejectsOversizeAndRedirect(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "/", http.StatusFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"value":"`+strings.Repeat("x", maxResponseBytes)+`"}`)
	}))
	defer server.Close()
	for target, path := range map[string]string{"oversized": "/", "redirect": "/redirect"} {
		c, _ := New(map[string]Source{target: {URL: server.URL + path, Fields: []Field{{Name: "sample_value", Unit: "count", Kind: series.Gauge, Path: "value"}}}})
		if _, err := c.Collect(context.Background(), target); err == nil {
			t.Errorf("expected rejection for %s", target)
		}
	}
}

func TestNewRejectsCredentialBearingURL(t *testing.T) {
	for _, raw := range []string{"http://user:pass@example.invalid/data", "https://example.invalid/data?token=placeholder"} {
		if _, err := New(map[string]Source{"target": {URL: raw, Fields: []Field{{Name: "sample_value", Unit: "count", Kind: series.Gauge, Path: "value"}}}}); err == nil {
			t.Errorf("accepted unsafe URL %s", raw)
		}
	}
}
