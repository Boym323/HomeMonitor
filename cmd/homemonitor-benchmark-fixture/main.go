// homemonitor-benchmark-fixture is an isolated synthetic exporter and a
// scheduler/queue adapter for architecture comparison runs. It is not a
// production service or a replacement for configured collectors.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Boym323/HomeMonitor/internal/benchmarkfixture"
	"github.com/Boym323/HomeMonitor/internal/engine"
	"github.com/Boym323/HomeMonitor/internal/engine/metricqueue"
	"github.com/Boym323/HomeMonitor/internal/series"
	"github.com/Boym323/HomeMonitor/internal/victoria"
)

func main() {
	if len(os.Args) < 2 {
		fatal("usage: homemonitor-benchmark-fixture serve|queue [options]")
	}
	switch os.Args[1] {
	case "serve":
		if err := serve(os.Args[2:]); err != nil {
			fatal(err.Error())
		}
	case "queue":
		if err := runQueue(os.Args[2:]); err != nil {
			fatal(err.Error())
		}
	default:
		fatal("mode must be serve or queue")
	}
}

func fatal(message string) { fmt.Fprintln(os.Stderr, message); os.Exit(2) }

func profileFlags(fs *flag.FlagSet) (*int, *int, *int, *time.Duration) {
	devices := fs.Int("devices", 24, "synthetic devices (1..24)")
	gauges := fs.Int("gauges", 200, "gauge series per device (1..200)")
	counters := fs.Int("counters", 200, "counter series per device (1..200)")
	interval := fs.Duration("interval", time.Minute, "planned sample interval")
	return devices, gauges, counters, interval
}

func makeProfile(devices, gauges, counters int, interval time.Duration) benchmarkfixture.Profile {
	return benchmarkfixture.Profile{Devices: devices, Gauges: gauges, Counters: counters, Interval: interval}
}

func serve(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	addr := fs.String("listen", "127.0.0.1:19090", "loopback listen address")
	burstSamples := fs.Int("burst-samples", 1, "timestamped samples per series for capacity stress (1..16)")
	devices, gauges, counters, interval := profileFlags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	p := makeProfile(*devices, *gauges, *counters, *interval)
	if err := p.Validate(); err != nil {
		return err
	}
	if *burstSamples < 1 || *burstSamples > 16 || *interval < time.Duration(*burstSamples)*2*time.Millisecond {
		return errors.New("burst-samples must be 1..16 with at least 2ms interval per sample")
	}
	host, _, err := net.SplitHostPort(*addr)
	if err != nil || net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback() {
		return errors.New("synthetic source must bind to an explicit loopback IP")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /json/{device}", func(w http.ResponseWriter, r *http.Request) {
		device, err := parseDevice(r.PathValue("device"), p.Devices)
		if err != nil {
			http.Error(w, "unknown synthetic device", http.StatusNotFound)
			return
		}
		// The production HTTP JSON collector accepts at most 128 mapped fields
		// per source. Keep this endpoint within that boundary even for the full
		// profile; the queue adapter below covers 400 fields per device.
		g, c := min(p.Gauges, 64), min(p.Counters, 64)
		if g+c > 128 {
			c = 128 - g
		}
		at := time.Now().UTC()
		body, err := benchmarkfixture.JSON(at, device, g, c)
		if err != nil {
			http.Error(w, "cannot generate synthetic JSON", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Fixture-Generated-At", at.Format(time.RFC3339Nano))
		w.Header().Set("X-Fixture-Sample-Timestamp-Ms", strconv.FormatInt(at.UnixMilli(), 10))
		_, _ = w.Write(body)
		log.Printf("fixture request path=%s generated_at=%s sample_timestamp_ms=%d fields=%d", r.URL.Path, at.Format(time.RFC3339Nano), at.UnixMilli(), len(benchmarkfixture.Samples(at, device, benchmarkfixture.Profile{Devices: 1, Gauges: g, Counters: c, Interval: p.Interval})))
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		at := time.Now().UTC()
		body := benchmarkfixture.PrometheusBurst(at, p, *burstSamples, p.Interval)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("X-Fixture-Generated-At", at.Format(time.RFC3339Nano))
		w.Header().Set("X-Fixture-Sample-Timestamp-Ms", strconv.FormatInt(at.UnixMilli(), 10))
		_, _ = ioWriteString(w, body)
		log.Printf("fixture request path=/metrics generated_at=%s sample_timestamp_ms=%d samples=%d burst_samples=%d", at.Format(time.RFC3339Nano), at.UnixMilli(), p.Devices*(p.Gauges+p.Counters)*(*burstSamples), *burstSamples)
	})
	server := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 20 * time.Second, MaxHeaderBytes: 16 << 10}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-stop
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	}()
	log.Printf("synthetic source listening on %s with profile devices=%d series_per_device=%d interval=%s", *addr, p.Devices, p.Gauges+p.Counters, p.Interval)
	err = server.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func ioWriteString(w http.ResponseWriter, value string) (int, error) { return fmt.Fprint(w, value) }

func parseDevice(raw string, devices int) (int, error) {
	if !strings.HasPrefix(raw, "synthetic-") {
		return 0, errors.New("invalid device")
	}
	n, err := strconv.Atoi(strings.TrimPrefix(raw, "synthetic-"))
	if err != nil || n < 1 || n > devices {
		return 0, errors.New("invalid device")
	}
	return n - 1, nil
}

type queueCollector struct {
	profile benchmarkfixture.Profile
	mu      sync.Mutex
	first   map[string]time.Time
	last    map[string]time.Time
	calls   map[string]uint64
	samples uint64
}

func (c *queueCollector) Collect(ctx context.Context, target string) ([]series.Sample, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	device, err := parseDevice(target, c.profile.Devices)
	if err != nil {
		return nil, err
	}
	at := time.Now().UTC()
	c.mu.Lock()
	if c.first[target].IsZero() {
		c.first[target] = at
	}
	c.last[target] = at
	c.calls[target]++
	c.samples += uint64(c.profile.Gauges + c.profile.Counters)
	c.mu.Unlock()
	return benchmarkfixture.Samples(at, device, c.profile), nil
}

func runQueue(args []string) error {
	fs := flag.NewFlagSet("queue", flag.ContinueOnError)
	dataDir := fs.String("data-dir", "", "fresh isolated persistent queue directory")
	vmURL := fs.String("vm-url", "http://127.0.0.1:18428", "isolated loopback VictoriaMetrics URL")
	keepPending := fs.Bool("keep-pending", false, "exit with durable pending batches for restart testing")
	runFor := fs.Duration("run-for", 0, "repeat scheduled cycles for this duration; zero runs one cycle")
	stopOnSaturation := fs.Bool("stop-on-saturation", false, "stop repeated cycles after the queue rejects a batch")
	collectionTimeout := fs.Duration("collection-timeout", time.Minute, "maximum wait for one scheduler cycle")
	drainTimeout := fs.Duration("drain-timeout", 2*time.Minute, "maximum wait for durable queue delivery after collection")
	devices, gauges, counters, interval := profileFlags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	p := makeProfile(*devices, *gauges, *counters, *interval)
	if err := p.Validate(); err != nil {
		return err
	}
	if *dataDir == "" {
		return errors.New("-data-dir is required")
	}
	if *drainTimeout < 0 || *drainTimeout > 10*time.Minute {
		return errors.New("-drain-timeout must be between 0 and 10 minutes")
	}
	if *collectionTimeout < time.Second || *collectionTimeout > 10*time.Minute {
		return errors.New("-collection-timeout must be between 1 second and 10 minutes")
	}
	if *runFor < 0 || *runFor > 24*time.Hour {
		return errors.New("-run-for must be between zero and 24 hours")
	}
	if *stopOnSaturation && *runFor == 0 {
		return errors.New("-stop-on-saturation requires a repeated -run-for")
	}
	u, err := url.Parse(*vmURL)
	if err != nil || u.Scheme != "http" || u.User != nil || u.Hostname() == "" || net.ParseIP(u.Hostname()) == nil || !net.ParseIP(u.Hostname()).IsLoopback() {
		return errors.New("-vm-url must be a loopback HTTP origin")
	}
	q, err := metricqueue.Open(*dataDir, 64<<20, victoria.Client{BaseURL: strings.TrimRight(*vmURL, "/")})
	if err != nil {
		return fmt.Errorf("open isolated HomeMonitor queue: %w", err)
	}
	defer q.Close()
	queueCtx, cancelQueue := context.WithCancel(context.Background())
	queueDone := make(chan error, 1)
	go func() { queueDone <- q.Run(queueCtx) }()
	collector := &queueCollector{
		profile: p,
		first:   make(map[string]time.Time, p.Devices),
		last:    make(map[string]time.Time, p.Devices),
		calls:   make(map[string]uint64, p.Devices),
	}
	tasks := make([]engine.Task, 0, p.Devices)
	for d := 0; d < p.Devices; d++ {
		device := benchmarkfixture.DeviceName(d)
		tasks = append(tasks, engine.Task{ID: fmt.Sprintf("fixture-%02d", d+1), Target: device, Interval: p.Interval, Timeout: min(p.Interval, 10*time.Second), Collector: collector, ConfigFingerprint: "synthetic-fixture-v1"})
	}
	scheduler := &engine.Scheduler{Tasks: tasks, Sink: q, Workers: min(24, p.Devices), Jitter: 0}
	runStarted := time.Now().UTC()
	schedulerCtx, cancelScheduler := context.WithCancel(context.Background())
	schedulerDone := make(chan error, 1)
	go func() { schedulerDone <- scheduler.Run(schedulerCtx) }()
	deadline := time.NewTimer(*collectionTimeout)
	ticker := time.NewTicker(20 * time.Millisecond)
	collected := false
	for !collected {
		select {
		case <-deadline.C:
			cancelScheduler()
			cancelQueue()
			<-schedulerDone
			<-queueDone
			return errors.New("timed out waiting for the first scheduled fixture sample")
		case <-ticker.C:
			statuses := scheduler.Status()
			if len(statuses) != p.Devices {
				continue
			}
			collected = true
			for _, status := range statuses {
				if status.LastRun.IsZero() || status.CollectorError || status.SampleCount != p.Gauges+p.Counters {
					collected = false
					break
				}
			}
		}
	}
	ticker.Stop()
	deadline.Stop()
	stopReason := "one_cycle"
	if *runFor > 0 {
		stopReason = "duration_elapsed"
		runDeadline := time.NewTimer(*runFor)
		poll := time.NewTicker(100 * time.Millisecond)
		lastProgress := time.Now()
		finished := false
		for !finished {
			select {
			case <-runDeadline.C:
				finished = true
			case <-poll.C:
				status := q.Status()
				if *stopOnSaturation && status.DroppedBatches > 0 {
					stopReason = "queue_saturated"
					finished = true
					continue
				}
				if time.Since(lastProgress) >= 30*time.Second {
					collector.mu.Lock()
					calls, samples := sumCalls(collector.calls), collector.samples
					collector.mu.Unlock()
					_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"progress_utc": time.Now().UTC(), "collection_calls": calls, "samples_collected": samples, "queue": status})
					lastProgress = time.Now()
				}
			}
		}
		poll.Stop()
		runDeadline.Stop()
	}
	cancelScheduler()
	<-schedulerDone
	if !*keepPending {
		flushDeadline := time.Now().Add(*drainTimeout)
		for q.Status().PendingBatches > 0 && time.Now().Before(flushDeadline) {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if !*keepPending && q.Status().PendingBatches > 0 {
		cancelQueue()
		if err := <-queueDone; err != nil {
			_ = q.Close()
			return fmt.Errorf("queue worker: %w", err)
		}
		_ = q.Close()
		return fmt.Errorf("queue did not drain before -drain-timeout; durable batches remain for restart recovery")
	}
	cancelQueue()
	if err := <-queueDone; err != nil {
		return fmt.Errorf("queue worker: %w", err)
	}
	if err := q.Close(); err != nil {
		return err
	}
	firstCollectionAt := make(map[string]string, p.Devices)
	lastCollectionAt := make(map[string]string, p.Devices)
	collectionCalls := make(map[string]uint64, p.Devices)
	collector.mu.Lock()
	for key, at := range collector.first {
		firstCollectionAt[key] = at.Format(time.RFC3339Nano)
	}
	for key, at := range collector.last {
		lastCollectionAt[key] = at.Format(time.RFC3339Nano)
	}
	for key, calls := range collector.calls {
		collectionCalls[key] = calls
	}
	totalSamples := collector.samples
	collector.mu.Unlock()
	report := map[string]any{"profile": p, "run_started_utc": runStarted, "run_ended_utc": time.Now().UTC(), "stop_reason": stopReason, "samples_per_cycle": p.Devices * (p.Gauges + p.Counters), "samples_collected": totalSamples, "collection_calls": sumCalls(collectionCalls), "collection_calls_by_device": collectionCalls, "first_collection_times_utc": firstCollectionAt, "last_collection_times_utc": lastCollectionAt, "scheduler_status": scheduler.Status(), "queue": q.Status(), "pending_preserved_for_restart": q.Status().PendingBatches > 0}
	return json.NewEncoder(os.Stdout).Encode(report)
}

func sumCalls(calls map[string]uint64) uint64 {
	var total uint64
	for _, count := range calls {
		total += count
	}
	return total
}
