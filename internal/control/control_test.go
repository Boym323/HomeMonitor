package control

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Boym323/HomeMonitor/internal/api"
)

func TestUnixControlRoundTripAndSocketPermissions(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0750); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(dir, "control.sock")
	wantStatus := api.RuntimeStatus{
		Collectors: map[string]any{"synthetic": map[string]any{"running": true}},
		Devices:    map[string]any{"fixture": map[string]any{"state": "available"}},
		Incidents:  []any{"open"}, IncidentJournalError: true,
		MetricQueue: map[string]any{"pending_batches": float64(1), "pending_bytes": float64(64)},
	}
	server, listener, err := NewServer(socket, func() (api.RuntimeStatus, error) {
		return wantStatus, nil
	}, func(limit int) (any, error) {
		if limit != 2 {
			return nil, errors.New("unexpected limit")
		}
		return []string{"oldest", "newest"}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
		select {
		case <-serveDone:
		case <-time.After(time.Second):
			t.Error("control server did not stop")
		}
	})

	info, err := os.Stat(socket)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0660 {
		t.Fatalf("socket permissions=%#o want 0660", info.Mode().Perm())
	}
	client := Client{SocketPath: socket}
	ctx := context.Background()
	gotStatus, err := client.RuntimeStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotStatus, wantStatus) {
		t.Fatalf("status=%+v want %+v", gotStatus, wantStatus)
	}
	gotHistory, err := client.IncidentHistory(ctx, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotHistory, []any{"oldest", "newest"}) {
		t.Fatalf("history=%#v", gotHistory)
	}
}

func TestAdminConfigurationOperationsUsePollerControlSocket(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0750); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(dir, "control.sock")
	var validated, saved, tested, savedVersion string
	server, listener, err := NewServerWithConfig(socket, nil, nil, ConfigFunctions{
		Read:     func(context.Context) ([]byte, error) { return []byte("collectors: []\n"), nil },
		Validate: func(_ context.Context, data []byte) error { validated = string(data); return nil },
		Save: func(_ context.Context, data []byte, version string) error {
			saved, savedVersion = string(data), version
			return nil
		},
		Test: func(_ context.Context, data []byte, id string) error { tested = string(data) + ":" + id; return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
		<-serveDone
	})
	client := Client{SocketPath: socket}
	ctx := context.Background()
	config, err := client.ReadConfig(ctx)
	if err != nil || string(config) != "collectors: []\n" {
		t.Fatalf("read config: %q, %v", config, err)
	}
	if err := client.ValidateConfig(ctx, []byte("candidate")); err != nil {
		t.Fatal(err)
	}
	if err := client.TestConfig(ctx, []byte("candidate"), "synthetic-http"); err != nil {
		t.Fatal(err)
	}
	version := strings.Repeat("a", 64)
	if err := client.SaveConfig(ctx, []byte("candidate"), version); err != nil {
		t.Fatal(err)
	}
	if validated != "candidate" || tested != "candidate:synthetic-http" || saved != "candidate" || savedVersion != version {
		t.Fatalf("configuration operations were not forwarded: %q %q %q %q", validated, tested, saved, savedVersion)
	}
}

func TestClientAcceptsAdditiveFieldsFromNewerPoller(t *testing.T) {
	body := `{"collectors":{"synthetic":{"running":false,"future_field":"accepted"}},"devices":{},"incidents":[],"metric_queue":{"pending_batches":0},"incident_journal_error":false,"future_status_field":{"schema":2}}`
	status, err := testControlClient(t, body).RuntimeStatus(context.Background())
	if err != nil {
		t.Fatalf("older API client rejected additive fields: %v", err)
	}
	if status.Collectors == nil || status.Devices == nil || status.Incidents == nil || status.MetricQueue == nil || status.IncidentJournalError {
		t.Fatalf("existing v1 fields were not preserved: %+v", status)
	}
}

func TestClientRejectsControlStatusMissingRequiredFields(t *testing.T) {
	cases := map[string]string{
		"incident journal status": `{"collectors":{},"devices":{},"incidents":[],"metric_queue":{}}`,
		"metric queue status":     `{"collectors":{},"devices":{},"incidents":[],"incident_journal_error":false}`,
		"invalid incident flag":   `{"collectors":{},"devices":{},"incidents":[],"metric_queue":{},"incident_journal_error":"false"}`,
		"invalid incidents shape": `{"collectors":{},"devices":{},"incidents":{},"metric_queue":{},"incident_journal_error":false}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := testControlClient(t, body).RuntimeStatus(context.Background()); err == nil {
				t.Fatal("accepted control status without a required protocol field")
			}
		})
	}
}

func TestClientRejectsTrailingControlJSON(t *testing.T) {
	body := `{"collectors":{},"devices":{},"incidents":[],"incident_journal_error":false}{}`
	if _, err := testControlClient(t, body).RuntimeStatus(context.Background()); err == nil {
		t.Fatal("accepted a second JSON value after the control status")
	}
}

func TestClientRejectsNonObjectControlStatus(t *testing.T) {
	if _, err := testControlClient(t, `null`).RuntimeStatus(context.Background()); err == nil {
		t.Fatal("accepted null as a control status object")
	}
}

func TestClientRejectsOversizedControlResponse(t *testing.T) {
	body := `{"collectors":{},"devices":{},"incidents":[],"incident_journal_error":false}` + strings.Repeat(" ", maxResponseBytes+1)
	if _, err := testControlClient(t, body).RuntimeStatus(context.Background()); err == nil {
		t.Fatal("accepted a response larger than the control protocol limit")
	}
}

func testControlClient(t *testing.T, body string) Client {
	t.Helper()
	dir := t.TempDir()
	socket := filepath.Join(dir, "control.sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	})}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		select {
		case <-serveDone:
		case <-time.After(time.Second):
			t.Error("test control server did not stop")
		}
	})

	return Client{SocketPath: socket}
}

func TestNewServerDoesNotReplaceExistingPath(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0750); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(dir, "control.sock")
	if err := os.WriteFile(socket, []byte("preserve"), 0600); err != nil {
		t.Fatal(err)
	}
	_, _, err := NewServer(socket, nil, nil)
	if err == nil {
		t.Fatal("accepted an existing path")
	}
	got, readErr := os.ReadFile(socket)
	if readErr != nil || string(got) != "preserve" {
		t.Fatalf("existing path was changed: data=%q err=%v", got, readErr)
	}
}

func TestNewServerAllowsOnlyOwnerAndControlGroupDirectoryAccess(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0750); err != nil {
		t.Fatal(err)
	}
	server, listener, err := NewServer(filepath.Join(dir, "control.sock"), nil, nil)
	if err != nil {
		t.Fatalf("rejects control-group directory: %v", err)
	}
	server.Close()
	listener.Close()
}

func TestNewServerRejectsDirectoryAccessibleToOtherUsers(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	_, _, err := NewServer(filepath.Join(dir, "control.sock"), nil, nil)
	if err == nil {
		t.Fatal("accepted a socket directory accessible to other users")
	}
}

func TestNewServerRejectsGroupWritableControlDirectory(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0770); err != nil {
		t.Fatal(err)
	}
	_, _, err := NewServer(filepath.Join(dir, "control.sock"), nil, nil)
	if err == nil {
		t.Fatal("accepted a group-writable control directory")
	}
}

func TestControlEndpointsRejectInvalidRequests(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0750); err != nil {
		t.Fatal(err)
	}
	socket := filepath.Join(dir, "control.sock")
	server, listener, err := NewServer(socket, func() (api.RuntimeStatus, error) {
		return api.RuntimeStatus{}, nil
	}, func(limit int) (any, error) { return nil, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	go server.Serve(listener)
	client := Client{SocketPath: socket}
	if _, err := client.IncidentHistory(context.Background(), 0); err == nil {
		t.Fatal("accepted invalid history limit")
	}
	if err := client.CheckHealth(context.Background()); err != nil {
		t.Fatalf("health endpoint failed: %v", err)
	}
}
