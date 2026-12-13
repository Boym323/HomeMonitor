package gpsd

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"testing"
	"time"
)

// TestGPSDRealDaemonIntegration is an opt-in Linux integration test. It runs
// an isolated upstream GPSD daemon and feeds it synthetic NMEA over loopback.
func TestGPSDRealDaemonIntegration(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux process credentials")
	}
	gpsd := os.Getenv("HOMEMONITOR_GPSD_BIN")
	if gpsd == "" {
		t.Skip("set HOMEMONITOR_GPSD_BIN to run the real-daemon integration")
	}
	info, err := os.Stat(gpsd)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		t.Fatalf("GPSD binary is unavailable or not executable: %s (%v)", gpsd, err)
	}

	feed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer feed.Close()
	feedPort := feed.Addr().(*net.TCPAddr).Port
	clientListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gpsdPort := clientListener.Addr().(*net.TCPAddr).Port
	_ = clientListener.Close()

	root, err := os.MkdirTemp("", "homemonitor-real-gpsd-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	args := []string{"-N", "-n", "-S", strconv.Itoa(gpsdPort), "-F", filepath.Join(root, "control.sock"), fmt.Sprintf("tcp://127.0.0.1:%d", feedPort)}
	var credentials *syscall.Credential
	if os.Geteuid() == 0 {
		account, err := user.Lookup("nobody")
		if err != nil {
			t.Skip("the nobody account is required for the root-run opt-in test")
		}
		uid, err := strconv.ParseUint(account.Uid, 10, 32)
		if err != nil {
			t.Skip("the nobody account has no numeric uid")
		}
		gid, err := strconv.ParseUint(account.Gid, 10, 32)
		if err != nil {
			t.Skip("the nobody account has no numeric gid")
		}
		if err := os.Chown(root, int(uid), int(gid)); err != nil {
			t.Fatal(err)
		}
		credentials = &syscall.Credential{Uid: uint32(uid), Gid: uint32(gid)}
	}

	logFile, err := os.Create(filepath.Join(root, "gpsd.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	cmd := exec.Command(gpsd, args...)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if credentials != nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: credentials}
	}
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

	connected := make(chan struct{}, 1)
	feedErrors := make(chan error, 1)
	go func() {
		conn, err := feed.Accept()
		if err != nil {
			feedErrors <- err
			return
		}
		connected <- struct{}{}
		defer conn.Close()
		for i := 0; i < 80; i++ {
			for _, sentence := range syntheticNMEA() {
				if _, err := conn.Write(sentence); err != nil {
					feedErrors <- err
					return
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-waitCh:
			procDone = true
			_ = logFile.Sync()
			contents, _ := os.ReadFile(filepath.Join(root, "gpsd.log"))
			t.Fatalf("disposable gpsd exited before becoming ready: %v; log=%s", err, string(contents))
		default:
		}
		conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(gpsdPort)), 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	probe, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(gpsdPort)), 100*time.Millisecond)
	if err != nil {
		_ = logFile.Sync()
		contents, _ := os.ReadFile(filepath.Join(root, "gpsd.log"))
		t.Fatalf("disposable gpsd did not listen on loopback: %v; log=%s", err, string(contents))
	}
	_ = probe.Close()
	select {
	case <-connected:
	case err := <-feedErrors:
		t.Fatalf("GPSD did not connect to synthetic NMEA source: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("GPSD did not connect to synthetic NMEA source")
	}

	collector, err := New(map[string]string{"synthetic-receiver": fmt.Sprintf("tcp://127.0.0.1:%d", gpsdPort)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	samples, err := collector.Collect(ctx, "synthetic-receiver")
	if err != nil {
		_ = logFile.Sync()
		contents, _ := os.ReadFile(filepath.Join(root, "gpsd.log"))
		t.Fatalf("real GPSD collector call failed: %v; log=%s", err, string(contents))
	}
	values := make(map[string]float64, len(samples))
	for _, sample := range samples {
		values[sample.Metric] = sample.Value
	}
	if values["gpsd_fix_mode"] != 3 || values["gpsd_satellites_used"] != 8 || values["gpsd_hdop"] != 0.9 {
		t.Fatalf("unexpected GPSD metrics: %v", values)
	}
	if len(samples) != 3 {
		t.Fatalf("got %d GPSD metrics; want 3", len(samples))
	}
}

func syntheticNMEA() [][]byte {
	now := time.Now().UTC()
	clock := now.Format("150405")
	date := now.Format("020106")
	payloads := []string{
		fmt.Sprintf("GPRMC,%s,A,4807.038,N,01131.000,E,022.4,084.4,%s,003.1,W", clock, date),
		fmt.Sprintf("GPGGA,%s,4807.038,N,01131.000,E,1,08,0.9,545.4,M,46.9,M,,", clock),
		"GPGSA,A,3,01,02,03,04,05,06,07,08,,,,,0.9,0.9,0.9",
		"GPGSV,2,1,08,01,40,083,41,02,17,273,40,03,10,153,39,04,30,063,38",
		"GPGSV,2,2,08,05,20,183,37,06,25,303,36,07,12,123,35,08,50,203,34",
	}
	lines := make([][]byte, 0, len(payloads))
	for _, payload := range payloads {
		checksum := byte(0)
		for i := 0; i < len(payload); i++ {
			checksum ^= payload[i]
		}
		lines = append(lines, []byte(fmt.Sprintf("$%s*%02X\r\n", payload, checksum)))
	}
	return lines
}
