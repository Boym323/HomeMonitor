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
	"strconv"
	"strings"
	"time"

	"github.com/Boym323/HomeMonitor/internal/api"
)

const (
	defaultSocketPath = "/run/homemonitor-control/control.sock"
	maxResponseBytes  = 2 << 20
)

type StatusFunc func() (api.RuntimeStatus, error)
type HistoryFunc func(limit int) (any, error)

func NewServer(socketPath string, status StatusFunc, history HistoryFunc) (*http.Server, net.Listener, error) {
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

func (c Client) get(ctx context.Context, path string, out any) error {
	socketPath := c.SocketPath
	if socketPath == "" {
		socketPath = defaultSocketPath
	}
	if !filepath.IsAbs(socketPath) || len(socketPath) > 100 || strings.ContainsRune(socketPath, '\x00') {
		return errors.New("control socket path is invalid")
	}
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: 500 * time.Millisecond}).DialContext(ctx, "unix", socketPath)
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: time.Second}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://homemonitor"+path, nil)
	if err != nil {
		return errors.New("control request could not be created")
	}
	response, err := client.Do(request)
	if err != nil {
		return errors.New("poller control socket is unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("poller control request returned status %d", response.StatusCode)
	}
	if out == nil {
		n, err := io.Copy(io.Discard, io.LimitReader(response.Body, maxResponseBytes+1))
		if err != nil {
			return errors.New("poller control response is invalid")
		}
		if n > maxResponseBytes {
			return errors.New("poller control response exceeds size limit")
		}
		return nil
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil || len(data) > maxResponseBytes {
		return errors.New("poller control response exceeds size limit or cannot be read")
	}
	data = bytes.TrimSpace(data)
	if len(data) == 0 || data[0] != '{' {
		return errors.New("poller control response is invalid")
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

var _ api.StatusProvider = Client{}
