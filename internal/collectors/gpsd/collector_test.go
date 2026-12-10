package gpsd

import (
	"bufio"
	"context"
	"errors"
	"net"
	"strconv"
	"testing"
	"time"
)

func TestCollectGPSDSyntheticTelemetry(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	address := listener.Addr().(*net.TCPAddr)
	port := strconv.Itoa(address.Port)
	requestLine := make(chan string, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		line, err := bufio.NewReader(conn).ReadString('\n')
		if err != nil {
			return
		}
		requestLine <- line
		_, _ = conn.Write([]byte("{\"class\":\"VERSION\"}\n" +
			"{\"class\":\"TPV\",\"mode\":3,\"lat\":51.5,\"lon\":-0.1,\"hdop\":0.9}\n" +
			"{\"class\":\"SKY\",\"uSat\":8}\n"))
	}()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	c, err := New(map[string]string{"receiver": "tcp://127.0.0.1:" + port})
	if err != nil {
		t.Fatal(err)
	}
	c.Now = func() time.Time { return now }
	samples, err := c.Collect(context.Background(), "receiver")
	if err != nil {
		t.Fatal(err)
	}
	if got := <-requestLine; got != "?WATCH={\"enable\":true,\"json\":true};\n" {
		t.Fatalf("unexpected GPSD request %q", got)
	}
	values := map[string]float64{}
	for _, sample := range samples {
		values[sample.Metric] = sample.Value
		if sample.Labels["device"] != "receiver" || sample.Labels["collector"] != "gpsd" || !sample.Time.Equal(now) {
			t.Errorf("unexpected sample metadata: %+v", sample)
		}
	}
	if values["gpsd_fix_mode"] != 3 || values["gpsd_satellites_used"] != 8 || values["gpsd_hdop"] != 0.9 {
		t.Fatalf("unexpected GPSD metrics: %v", values)
	}
	if _, found := values["gpsd_latitude_degrees"]; found {
		t.Fatal("GPS coordinates must not be collected")
	}
}

func TestCollectGPSDRejectsOversizedResponse(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = bufio.NewReader(conn).ReadString('\n')
		_, _ = conn.Write([]byte("x" + string(make([]byte, maxLineBytes)) + "\n"))
	}()
	address := listener.Addr().(*net.TCPAddr)
	c, err := New(map[string]string{"receiver": "tcp://127.0.0.1:" + strconv.Itoa(address.Port)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Collect(context.Background(), "receiver"); err == nil {
		t.Fatal("expected oversized GPSD line rejection")
	}
}

func TestCollectGPSDRespectsContextDeadline(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = bufio.NewReader(conn).ReadString('\n')
		var buffer [1]byte
		_, _ = conn.Read(buffer[:])
	}()
	address := listener.Addr().(*net.TCPAddr)
	c, err := New(map[string]string{"receiver": "tcp://127.0.0.1:" + strconv.Itoa(address.Port)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	started := time.Now()
	if _, err := c.Collect(ctx, "receiver"); err == nil {
		t.Fatal("expected context deadline to stop GPSD read")
	}
	if time.Since(started) > 500*time.Millisecond {
		t.Fatal("GPSD read exceeded its context deadline")
	}
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatalf("unexpected context state: %v", ctx.Err())
	}
}
