package chrony

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"
)

// TestChronyRealDaemonIntegration is an opt-in Linux integration test. It
// starts an isolated chronyd with no NTP sources, no NTP or UDP command port,
// and -x so it cannot change the system clock. Set both binary variables to
// run it against a disposable Chrony package extraction.
func TestChronyRealDaemonIntegration(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux Unix-domain sockets")
	}
	chronyd := os.Getenv("HOMEMONITOR_CHRONYD_BIN")
	chronyc := os.Getenv("HOMEMONITOR_CHRONYC_BIN")
	if chronyd == "" || chronyc == "" {
		t.Skip("set HOMEMONITOR_CHRONYD_BIN and HOMEMONITOR_CHRONYC_BIN to run the real-daemon integration")
	}
	for _, path := range []string{chronyd, chronyc} {
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
			t.Fatalf("Chrony binary is unavailable or not executable: %s (%v)", path, err)
		}
	}

	var root string
	chronydArgs := []string{"-x", "-n", "-U"}
	runUID, runGID := -1, -1
	if os.Geteuid() == 0 {
		// chronyd drops privileges when root starts it. Use a package-wide
		// existing unprivileged user; place the state dir directly under /tmp
		// so that account can traverse to its private socket directory.
		account, err := user.Lookup("nobody")
		if err != nil {
			t.Skip("the nobody account is required for the root-run opt-in test")
		}
		runUID, err = strconv.Atoi(account.Uid)
		if err != nil {
			t.Skip("the nobody account has no numeric uid")
		}
		runGID, err = strconv.Atoi(account.Gid)
		if err != nil {
			t.Skip("the nobody account has no numeric gid")
		}
		root, err = os.MkdirTemp("/tmp", "homemonitor-real-chrony-")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(root, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chown(root, runUID, runGID); err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(root)
		chronydArgs = append(chronydArgs, "-u", account.Username)
	} else {
		root = t.TempDir()
		defer os.RemoveAll(root)
	}

	socket := filepath.Join(root, "chronyd.sock")
	config := fmt.Sprintf("driftfile %s\npidfile %s\nbindcmdaddress %s\ncmdport 0\nport 0\n", filepath.Join(root, "drift"), filepath.Join(root, "pid"), socket)
	configPath := filepath.Join(root, "chrony.conf")
	if err := os.WriteFile(configPath, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	if os.Geteuid() == 0 {
		if err := os.Chown(configPath, runUID, runGID); err != nil {
			t.Fatal(err)
		}
	}
	logFile, err := os.Create(filepath.Join(root, "chronyd.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	args := append(chronydArgs, "-f", configPath)
	cmd := exec.Command(chronyd, args...)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()
	procDone := false
	defer func() {
		if !procDone {
			_ = cmd.Process.Signal(os.Interrupt)
			select {
			case <-waitCh:
			case <-time.After(5 * time.Second):
				_ = cmd.Process.Kill()
				<-waitCh
			}
		}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-waitCh:
			procDone = true
			_ = logFile.Sync()
			contents, _ := os.ReadFile(filepath.Join(root, "chronyd.log"))
			t.Fatalf("disposable chronyd exited before creating its socket: %v; log=%s", err, string(contents))
		default:
		}
		if info, err := os.Stat(socket); err == nil && info.Mode()&os.ModeSocket != 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if info, err := os.Stat(socket); err != nil || info.Mode()&os.ModeSocket == 0 {
		_ = logFile.Sync()
		contents, _ := os.ReadFile(filepath.Join(root, "chronyd.log"))
		t.Fatalf("disposable chronyd socket did not appear: %v; log=%s", err, string(contents))
	}

	collector, err := New(map[string]Source{"synthetic-chrony": {Socket: "unix://" + socket, Timeout: 2 * time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	collector.Binary = chronyc
	samples, err := collector.Collect(context.Background(), "synthetic-chrony")
	if err != nil {
		t.Fatal(err)
	}
	if len(samples) != 9 {
		t.Fatalf("got %d Chrony samples; want 9", len(samples))
	}
	var syncState *int
	for i := range samples {
		if samples[i].Metric == "chrony_synchronized" {
			value := int(samples[i].Value)
			syncState = &value
		}
	}
	if syncState == nil || *syncState != 0 {
		t.Fatalf("unsynchronized disposable chronyd should report state 0; sample=%v", syncState)
	}
}
