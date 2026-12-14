// Package control exposes the poller's read-only runtime state to the API
// process over a permission-restricted Unix domain socket.
package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Boym323/HomeMonitor/internal/api"
	"github.com/Boym323/HomeMonitor/internal/config"
)

const (
	defaultSocketPath = "/run/homemonitor-control/control.sock"
	maxResponseBytes  = 2 << 20
)

var apiCollectorID = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)
var apiConfigVersion = regexp.MustCompile(`^[a-f0-9]{64}$`)

type StatusFunc func() (api.RuntimeStatus, error)
type HistoryFunc func(limit int) (any, error)
type ConfigFunctions struct {
	Read     func(context.Context) ([]byte, error)
	Validate func(context.Context, []byte) error
	Save     func(context.Context, []byte, string) error
	Test     func(context.Context, []byte, string) error
}

func NewServer(socketPath string, status StatusFunc, history HistoryFunc) (*http.Server, net.Listener, error) {
	return NewServerWithConfig(socketPath, status, history, ConfigFunctions{})
}

func NewServerWithConfig(socketPath string, status StatusFunc, history HistoryFunc, configOps ConfigFunctions) (*http.Server, net.Listener, error) {
	if socketPath == "" {
		socketPath = defaultSocketPath
	}
	if !filepath.IsAbs(socketPath) || strings.ContainsRune(socketPath, '\x00') || len(socketPath) > 100 {
		return nil, nil, errors.New("control socket path is invalid")
	}
	parent, err := os.Lstat(filepath.Dir(socketPath))
	if err != nil || !parent.IsDir() {
		return nil, nil, errors.New("control socket directory must allow its owner and control group only")
	}
	permissions := parent.Mode().Perm()
	if permissions&0700 != 0700 || permissions&0050 != 0050 || permissions&0027 != 0 {
		return nil, nil, errors.New("control socket directory must allow its owner and control group only")
	}
	if _, err := os.Lstat(socketPath); err == nil {
		return nil, nil, errors.New("control socket path already exists")
	} else if !os.IsNotExist(err) {
		return nil, nil, errors.New("control socket path is unavailable")
	}
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		return nil, nil, errors.New("control socket could not be opened")
	}
	if err := os.Chmod(socketPath, 0660); err != nil {
		_ = listener.Close()
		return nil, nil, errors.New("control socket permissions could not be set")
	}
	if unixListener, ok := listener.(*net.UnixListener); ok {
		unixListener.SetUnlinkOnClose(true)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, _ *http.Request) {
		if status == nil {
			http.Error(w, "status unavailable", http.StatusServiceUnavailable)
			return
		}
		value, err := status()
		if err != nil {
			http.Error(w, "status unavailable", http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, value)
	})
	mux.HandleFunc("GET /v1/incidents", func(w http.ResponseWriter, r *http.Request) {
		if history == nil {
			http.Error(w, "incident history unavailable", http.StatusServiceUnavailable)
			return
		}
		limit := 100
		for key, values := range r.URL.Query() {
			if key != "limit" || len(values) != 1 {
				http.Error(w, "invalid query parameters", http.StatusBadRequest)
				return
			}
		}
		if raw := r.URL.Query().Get("limit"); raw != "" {
			parsed, err := strconv.Atoi(raw)
			if err != nil || parsed < 1 || parsed > 1000 {
				http.Error(w, "invalid history limit", http.StatusBadRequest)
				return
			}
			limit = parsed
		}
		items, err := history(limit)
		if err != nil {
			http.Error(w, "incident history unavailable", http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, map[string]any{"incidents": items})
	})
	mux.HandleFunc("GET /v1/config", func(w http.ResponseWriter, r *http.Request) {
		if configOps.Read == nil || r.URL.RawQuery != "" {
			http.Error(w, "configuration unavailable", http.StatusServiceUnavailable)
			return
		}
		data, err := configOps.Read(r.Context())
		if err != nil || len(data) > 1<<20 {
			http.Error(w, "configuration unavailable", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(data)
	})
	configAction := func(fn func(context.Context, []byte, string) error, queryName string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if fn == nil || (queryName == "" && r.URL.RawQuery != "") {
				http.Error(w, "configuration operation unavailable", http.StatusServiceUnavailable)
				return
			}
			collectorID := ""
			if queryName != "" {
				values := r.URL.Query()
				value := values.Get(queryName)
				valid := (queryName == "collector_id" && apiCollectorID.MatchString(value)) || (queryName == "expected_version" && apiConfigVersion.MatchString(value))
				if len(values) != 1 || len(values[queryName]) != 1 || !valid {
					http.Error(w, "configuration query value is required", http.StatusBadRequest)
					return
				}
				collectorID = value
			}
			data, err := io.ReadAll(io.LimitReader(r.Body, (1<<20)+1))
			if err != nil || len(data) > 1<<20 {
				http.Error(w, "configuration exceeds size limit", http.StatusRequestEntityTooLarge)
				return
			}
			if err := fn(r.Context(), data, collectorID); err != nil {
				status := http.StatusUnprocessableEntity
				if queryName == "collector_id" {
					status = http.StatusBadGateway
				} else if errors.Is(err, config.ErrVersionConflict) {
					status = http.StatusConflict
				}
				http.Error(w, "configuration operation rejected", status)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		}
	}
	mux.HandleFunc("POST /v1/config/validate", configAction(func(ctx context.Context, data []byte, _ string) error {
		return configOps.Validate(ctx, data)
	}, ""))
	mux.HandleFunc("POST /v1/config/test", configAction(configOps.Test, "collector_id"))
	mux.HandleFunc("PUT /v1/config", configAction(func(ctx context.Context, data []byte, version string) error {
		return configOps.Save(ctx, data, version)
	}, "expected_version"))
	return &http.Server{Handler: mux, ReadHeaderTimeout: time.Second, MaxHeaderBytes: 4096}, listener, nil
}

func writeJSON(w http.ResponseWriter, value any) {
	data, err := json.Marshal(value)
	if err != nil || len(data) > maxResponseBytes {
		http.Error(w, "response unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

type Client struct {
	SocketPath string
}

type statusError struct{ status int }

func (e statusError) Error() string {
	return fmt.Sprintf("poller control request returned status %d", e.status)
}

func (c Client) RuntimeStatus(ctx context.Context) (api.RuntimeStatus, error) {
	var fields map[string]json.RawMessage
	if err := c.get(ctx, "/v1/status", &fields); err != nil {
		return api.RuntimeStatus{}, err
	}
	if !jsonObject(fields["collectors"]) || !jsonObject(fields["devices"]) ||
		!jsonArray(fields["incidents"]) || !jsonObject(fields["metric_queue"]) ||
		(!bytes.Equal(bytes.TrimSpace(fields["incident_journal_error"]), []byte("true")) &&
			!bytes.Equal(bytes.TrimSpace(fields["incident_journal_error"]), []byte("false"))) {
		return api.RuntimeStatus{}, errors.New("poller control status is missing required fields or has invalid field types")
	}
	data, err := json.Marshal(fields)
	if err != nil {
		return api.RuntimeStatus{}, errors.New("poller control status is invalid")
	}
	var status api.RuntimeStatus
	if err := json.Unmarshal(data, &status); err != nil {
		return api.RuntimeStatus{}, errors.New("poller control status is invalid")
	}
	return status, nil
}

func jsonObject(data json.RawMessage) bool {
	data = bytes.TrimSpace(data)
	return len(data) > 0 && data[0] == '{'
}

func jsonArray(data json.RawMessage) bool {
	data = bytes.TrimSpace(data)
	return len(data) > 0 && data[0] == '['
}

func (c Client) IncidentHistory(ctx context.Context, limit int) (any, error) {
	if limit < 1 || limit > 1000 {
		return nil, errors.New("incident history limit is invalid")
	}
	var response struct {
		Incidents any `json:"incidents"`
	}
	path := "/v1/incidents?limit=" + url.QueryEscape(strconv.Itoa(limit))
	if err := c.get(ctx, path, &response); err != nil {
		return nil, err
	}
	return response.Incidents, nil
}

func (c Client) CheckHealth(ctx context.Context) error {
	return c.get(ctx, "/v1/healthz", nil)
}

func (c Client) ReadConfig(ctx context.Context) ([]byte, error) {
	return c.requestTimeout(ctx, http.MethodGet, "/v1/config", nil, "application/yaml", 2*time.Second)
}

func (c Client) ValidateConfig(ctx context.Context, data []byte) error {
	_, err := c.requestTimeout(ctx, http.MethodPost, "/v1/config/validate", data, "application/yaml", 8*time.Second)
	return err
}

func (c Client) SaveConfig(ctx context.Context, data []byte, version string) error {
	if !apiConfigVersion.MatchString(version) {
		return errors.New("configuration version is invalid")
	}
	path := "/v1/config?expected_version=" + url.QueryEscape(version)
	_, err := c.requestTimeout(ctx, http.MethodPut, path, data, "application/yaml", 12*time.Second)
	var status statusError
	if errors.As(err, &status) && status.status == http.StatusConflict {
		return api.ErrConfigConflict
	}
	return err
}

func (c Client) TestConfig(ctx context.Context, data []byte, collectorID string) error {
	if !apiCollectorID.MatchString(collectorID) {
		return errors.New("collector id is invalid")
	}
	path := "/v1/config/test?collector_id=" + url.QueryEscape(collectorID)
	_, err := c.requestTimeout(ctx, http.MethodPost, path, data, "application/yaml", 12*time.Second)
	return err
}

func (c Client) get(ctx context.Context, path string, out any) error {
	data, err := c.request(ctx, http.MethodGet, path, nil, "")
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(out); err != nil {
		return errors.New("poller control response is invalid")
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return errors.New("poller control response has trailing data")
	}
	return nil
}

func (c Client) request(ctx context.Context, method, path string, body []byte, contentType string) ([]byte, error) {
	return c.requestTimeout(ctx, method, path, body, contentType, time.Second)
}

func (c Client) requestTimeout(ctx context.Context, method, path string, body []byte, contentType string, timeout time.Duration) ([]byte, error) {
	socketPath := c.SocketPath
	if socketPath == "" {
		socketPath = defaultSocketPath
	}
	if !filepath.IsAbs(socketPath) || len(socketPath) > 100 || strings.ContainsRune(socketPath, '\x00') {
		return nil, errors.New("control socket path is invalid")
	}
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 500 * time.Millisecond}).DialContext(ctx, "unix", socketPath)
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: timeout}
	request, err := http.NewRequestWithContext(ctx, method, "http://homemonitor"+path, bytes.NewReader(body))
	if err != nil {
		return nil, errors.New("control request could not be created")
	}
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, errors.New("poller control socket is unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		if response.StatusCode == http.StatusNoContent {
			return nil, nil
		}
		return nil, statusError{status: response.StatusCode}
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil || len(data) > maxResponseBytes {
		return nil, errors.New("poller control response exceeds size limit or cannot be read")
	}
	return data, nil
}

var _ api.StatusProvider = Client{}
var _ api.AdminService = Client{}
