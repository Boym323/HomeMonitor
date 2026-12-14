package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/Boym323/HomeMonitor/internal/alerts"
	"github.com/Boym323/HomeMonitor/internal/api"
	"github.com/Boym323/HomeMonitor/internal/collectors/chrony"
	"github.com/Boym323/HomeMonitor/internal/collectors/gpsd"
	"github.com/Boym323/HomeMonitor/internal/collectors/httpjson"
	"github.com/Boym323/HomeMonitor/internal/collectors/self"
	"github.com/Boym323/HomeMonitor/internal/collectors/snmp"
	"github.com/Boym323/HomeMonitor/internal/config"
	"github.com/Boym323/HomeMonitor/internal/control"
	"github.com/Boym323/HomeMonitor/internal/engine"
	"github.com/Boym323/HomeMonitor/internal/engine/metricqueue"
	"github.com/Boym323/HomeMonitor/internal/victoria"
	"gopkg.in/yaml.v3"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "compatibility" {
		fmt.Println(string(compatibilityMetadata()))
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "validate-config" {
		if err := validateConfiguration(os.Args[2:]); err != nil {
			log.Fatal("configuration preflight failed")
		}
		fmt.Println("configuration valid")
		return
	}
	mode, err := processMode(os.Getenv("HOMEMONITOR_PROCESS_MODE"))
	if err != nil {
		log.Fatal(err)
	}
	if mode == "all" {
		runAll()
		return
	}
	runSeparated(mode)
}

func compatibilityMetadata() []byte {
	return []byte(fmt.Sprintf("{\"incident_journal\":%d,\"metric_queue\":%d,\"scheduler_state\":%d}", alerts.JournalSchemaVersion, metricqueue.QueueSchemaVersion, engine.SchedulerStateSchemaVersion))
}

func validateConfiguration(args []string) error {
	flags := flag.NewFlagSet("validate-config", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	path := flags.String("config", os.Getenv("HOMEMONITOR_CONFIG"), "collector inventory path")
	dataDir := flags.String("data-dir", os.Getenv("HOMEMONITOR_DATA_DIR"), "persistent data directory")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 {
		return errors.New("invalid preflight arguments")
	}
	inventory, err := loadInventory(*path)
	if err != nil {
		return errors.New("collector inventory is invalid")
	}
	if len(inventory.AlertRules) > 0 && *dataDir == "" {
		return errors.New("persistent data directory is required for alert rules")
	}
	if _, err := buildTasks(inventory); err != nil {
		return errors.New("collector configuration is invalid")
	}
	return nil
}

func processMode(raw string) (string, error) {
	if raw == "" {
		return "all", nil
	}
	switch raw {
	case "all", "api", "poller":
		return raw, nil
	default:
		return "", errors.New("HOMEMONITOR_PROCESS_MODE must be all, api, or poller")
	}
}

func runAll() {
	addr := os.Getenv("HOMEMONITOR_LISTEN_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	if err := api.LoopbackAddress(addr); err != nil {
		log.Fatal(err)
	}
	vmURL := os.Getenv("HOMEMONITOR_VICTORIA_URL")
	if vmURL == "" {
		vmURL = "http://127.0.0.1:8428"
	}
	if err := api.ValidateStorageURL(vmURL); err != nil {
		log.Fatal(err)
	}
	configPath := os.Getenv("HOMEMONITOR_CONFIG")
	inventory, configVersion, err := loadInventorySnapshot(configPath)
	if err != nil {
		log.Fatal(err)
	}
	var alertProcessor *alerts.Processor
	dataDir := os.Getenv("HOMEMONITOR_DATA_DIR")
	if dataDir == "" {
		log.Fatal("HOMEMONITOR_DATA_DIR is required for the persistent metric queue")
	}
	ownership, err := acquirePollerOwnership(dataDir)
	if err != nil {
		log.Fatal(err)
	}
	defer ownership.Close()
	var incidentJournal alerts.Journal
	if dataDir != "" {
		journal, err := alerts.NewFileJournal(filepath.Join(dataDir, "incidents.jsonl"))
		if err != nil {
			log.Fatal("incident journal unavailable")
		}
		incidentJournal = journal
	}
	alertProcessor, err = alerts.New(inventory.AlertRules, incidentJournal)
	if err != nil {
		log.Fatal(err)
	}
	tasks, err := buildInitialTasks(inventory)
	if err != nil {
		log.Fatal(err)
	}
	metricQueue, err := metricqueue.Open(filepath.Join(dataDir, "metric-queue"), 64<<20, victoria.Client{BaseURL: vmURL})
	if err != nil {
		log.Fatal("persistent metric queue unavailable")
	}
	stateStore, err := engine.NewFileStateStore(filepath.Join(dataDir, "scheduler-state.json"))
	if err != nil {
		log.Fatal("scheduler state store unavailable")
	}
	metricSink := engine.Sink(metricQueue)
	var scheduler *engine.Scheduler
	metricSink = alerts.Sink{Next: metricSink, Processor: alertProcessor, StaleAfterFunc: func() time.Duration {
		if scheduler == nil {
			return 5 * time.Minute
		}
		return max(5*time.Minute, 2*scheduler.MaxTaskInterval())
	}}
	scheduler = &engine.Scheduler{
		Tasks: tasks, Sink: metricSink, Workers: 4, Jitter: 2 * time.Second, StateStore: stateStore,
		OnResult: func(task engine.Task, at time.Time, collectionOK bool) {
			if alertProcessor != nil {
				if err := alertProcessor.CollectorResult(task.Target, task.ID, !collectionOK, at); err != nil {
					log.Print("collector incident journal write failed")
				}
			}
		},
	}
	runCtx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()
	schedulerDone := make(chan error, 1)
	queueDone := make(chan error, 1)
	schedulerStarted := make(chan struct{})
	go func() {
		err := runSchedulerAfterQueueDrain(runCtx, metricQueue, scheduler, schedulerStarted)
		schedulerDone <- err
		if err != nil {
			log.Printf("collector scheduler stopped: %v", err)
		}
	}()
	go func() {
		err := metricQueue.Run(runCtx)
		queueDone <- err
		if err != nil {
			log.Printf("metric queue stopped: %v", err)
		}
	}()
	workerFailure, workersDone := superviseWorkers(runCtx, schedulerDone, queueDone)
	if configPath != "" {
		go watchConfigAfterSchedulerStart(runCtx, schedulerStarted, configPath, configVersion, func() error {
			return reloadPollerConfig(runCtx, configPath, scheduler, alertProcessor)
		})
	}
	webDir := os.Getenv("HOMEMONITOR_WEB_DIR")
	if webDir == "" {
		webDir = filepath.Join("web", "dist")
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	apiHandler := api.Handler{
		Store:             victoria.Client{BaseURL: vmURL},
		Admin:             &pollerAdmin{path: configPath, scheduler: scheduler, alerts: alertProcessor},
		AdminToken:        os.Getenv("HOMEMONITOR_ADMIN_TOKEN"),
		SystemStatus:      func() any { return systemDiagnostics(dataDir) },
		CollectorStatus:   func() any { return scheduler.Status() },
		DeviceStatus:      func() any { return scheduler.DeviceStatuses(time.Now()) },
		MetricQueueStatus: func() any { return metricQueue.Status() },
	}
	if alertProcessor != nil {
		apiHandler.IncidentStatus = func() any { return alertProcessor.Active() }
		apiHandler.IncidentHistory = func(limit int) (any, error) { return alertProcessor.History(limit) }
		apiHandler.IncidentJournalError = alertProcessor.JournalFailed
	}
	mux.Handle("/api/v1/", apiHandler.Routes())
	mux.Handle("/", http.FileServer(http.Dir(webDir)))

	server := &http.Server{
		Addr:              addr,
		Handler:           api.SecureHeaders(mux),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
		WriteTimeout:      15 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	log.Printf("HomeMonitor development service listening on %s", addr)
	go func() {
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	workerErr := waitForStopOrWorkerFailure(stop, workerFailure)
	shutdownErr := shutdownAfterQueueDrain(scheduler, schedulerStarted, func() error {
		return shutdownService(server, cancelRun, workersDone, 10*time.Second)
	})
	if shutdownErr != nil {
		log.Printf("graceful shutdown failed: %v", shutdownErr)
	}
	if err := metricQueue.Close(); err != nil {
		log.Printf("metric queue close failed: %v", err)
	}
	if workerErr != nil {
		log.Fatalf("background worker failed; service stopped for systemd recovery: %v", workerErr)
	}
	if shutdownErr != nil {
		log.Fatal("service shutdown was incomplete")
	}
}

func runSeparated(mode string) {
	vmURL := os.Getenv("HOMEMONITOR_VICTORIA_URL")
	if vmURL == "" {
		vmURL = "http://127.0.0.1:8428"
	}
	if err := api.ValidateStorageURL(vmURL); err != nil {
		log.Fatal(err)
	}

	var scheduler *engine.Scheduler
	var alertProcessor *alerts.Processor
	var schedulerDone chan error
	var schedulerStarted chan struct{}
	var workersDone <-chan error
	var metricQueue *metricqueue.Queue
	var cancelRun context.CancelFunc
	var workerFailure <-chan error
	var controlServer *http.Server
	var server *http.Server
	var pollerOwnership *os.File
	if mode == "poller" {
		var err error
		var configVersion [32]byte
		pollerOwnership, err = acquirePollerOwnership(os.Getenv("HOMEMONITOR_DATA_DIR"))
		if err != nil {
			log.Fatal(err)
		}
		defer pollerOwnership.Close()
		scheduler, alertProcessor, metricQueue, configVersion, err = newPoller(vmURL)
		if err != nil {
			log.Fatal(err)
		}
		runCtx, cancel := context.WithCancel(context.Background())
		cancelRun = cancel
		schedulerDone = make(chan error, 1)
		queueDone := make(chan error, 1)
		schedulerStarted = make(chan struct{})
		go func() {
			err := runSchedulerAfterQueueDrain(runCtx, metricQueue, scheduler, schedulerStarted)
			schedulerDone <- err
			if err != nil {
				log.Printf("collector scheduler stopped: %v", err)
			}
		}()
		go func() {
			err := metricQueue.Run(runCtx)
			queueDone <- err
			if err != nil {
				log.Printf("metric queue stopped: %v", err)
			}
		}()
		configPath := os.Getenv("HOMEMONITOR_CONFIG")
		if configPath != "" {
			go watchConfigAfterSchedulerStart(runCtx, schedulerStarted, configPath, configVersion, func() error {
				return reloadPollerConfig(runCtx, configPath, scheduler, alertProcessor)
			})
		}
		var listener net.Listener
		admin := &pollerAdmin{path: os.Getenv("HOMEMONITOR_CONFIG"), scheduler: scheduler, alerts: alertProcessor}
		controlServer, listener, err = control.NewServerWithConfig(os.Getenv("HOMEMONITOR_CONTROL_SOCKET"), func() (api.RuntimeStatus, error) {
			status := api.RuntimeStatus{Collectors: scheduler.Status(), Devices: scheduler.DeviceStatuses(time.Now()), Incidents: []string{}, MetricQueue: metricQueue.Status(), System: systemDiagnostics(os.Getenv("HOMEMONITOR_DATA_DIR"))}
			if alertProcessor != nil {
				status.Incidents = alertProcessor.Active()
				status.IncidentJournalError = alertProcessor.JournalFailed()
			}
			return status, nil
		}, func(limit int) (any, error) {
			if alertProcessor == nil {
				return []string{}, nil
			}
			return alertProcessor.History(limit)
		}, control.ConfigFunctions{
			Read: admin.ReadConfig, Validate: admin.ValidateConfig,
			Save: admin.SaveConfig, Test: admin.TestConfig,
		})
		if err != nil {
			cancelRun()
			log.Fatal(err)
		}
		// Shutdown can race with Serve starting. Closing the listener explicitly
		// guarantees the Unix socket path is removed even if Serve never accepted it.
		defer listener.Close()
		controlDone := serveControlServer(controlServer, listener)
		workerFailure, workersDone = superviseWorkers(runCtx, schedulerDone, queueDone, controlDone)
	} else {
		addr := os.Getenv("HOMEMONITOR_LISTEN_ADDR")
		if addr == "" {
			addr = "127.0.0.1:8080"
		}
		if err := api.LoopbackAddress(addr); err != nil {
			log.Fatal(err)
		}
		webDir := os.Getenv("HOMEMONITOR_WEB_DIR")
		if webDir == "" {
			webDir = filepath.Join("web", "dist")
		}
		mux := http.NewServeMux()
		mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write([]byte("ok\n"))
		})
		apiHandler := api.Handler{
			Store:          victoria.Client{BaseURL: vmURL},
			StatusProvider: control.Client{SocketPath: os.Getenv("HOMEMONITOR_CONTROL_SOCKET")},
			Admin:          control.Client{SocketPath: os.Getenv("HOMEMONITOR_CONTROL_SOCKET")},
			AdminToken:     os.Getenv("HOMEMONITOR_ADMIN_TOKEN"),
		}
		mux.Handle("/api/v1/", apiHandler.Routes())
		mux.Handle("/", http.FileServer(http.Dir(webDir)))
		server = &http.Server{
			Addr: addr, Handler: api.SecureHeaders(mux), ReadHeaderTimeout: 5 * time.Second,
			IdleTimeout: 60 * time.Second, WriteTimeout: 15 * time.Second, MaxHeaderBytes: 16 << 10,
		}
		log.Printf("HomeMonitor API service listening on %s", addr)
		go func() {
			if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatal(err)
			}
		}()
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	workerErr := waitForStopOrWorkerFailure(stop, workerFailure)
	shutdownErr := shutdownAfterQueueDrain(scheduler, schedulerStarted, func() error {
		return shutdownProcesses(server, controlServer, cancelRun, workersDone, 10*time.Second)
	})
	if shutdownErr != nil {
		log.Printf("graceful shutdown failed: %v", shutdownErr)
	}
	if metricQueue != nil {
		if err := metricQueue.Close(); err != nil {
			log.Printf("metric queue close failed: %v", err)
		}
	}
	if workerErr != nil {
		log.Fatalf("background worker failed; service stopped for systemd recovery: %v", workerErr)
	}
	if shutdownErr != nil {
		log.Fatal("service shutdown was incomplete")
	}
}

func newPoller(vmURL string) (*engine.Scheduler, *alerts.Processor, *metricqueue.Queue, [32]byte, error) {
	configPath := os.Getenv("HOMEMONITOR_CONFIG")
	inventory, configVersion, err := loadInventorySnapshot(configPath)
	if err != nil {
		return nil, nil, nil, [32]byte{}, err
	}
	dataDir := os.Getenv("HOMEMONITOR_DATA_DIR")
	if dataDir == "" {
		return nil, nil, nil, [32]byte{}, errors.New("HOMEMONITOR_DATA_DIR is required for the persistent metric queue")
	}
	var incidentJournal alerts.Journal
	if dataDir != "" {
		journal, err := alerts.NewFileJournal(filepath.Join(dataDir, "incidents.jsonl"))
		if err != nil {
			return nil, nil, nil, [32]byte{}, errors.New("incident journal unavailable")
		}
		incidentJournal = journal
	}
	alertProcessor, err := alerts.New(inventory.AlertRules, incidentJournal)
	if err != nil {
		return nil, nil, nil, [32]byte{}, err
	}
	tasks, err := buildInitialTasks(inventory)
	if err != nil {
		return nil, nil, nil, [32]byte{}, err
	}
	metricQueue, err := metricqueue.Open(filepath.Join(dataDir, "metric-queue"), 64<<20, victoria.Client{BaseURL: vmURL})
	if err != nil {
		return nil, nil, nil, [32]byte{}, errors.New("persistent metric queue unavailable")
	}
	stateStore, err := engine.NewFileStateStore(filepath.Join(dataDir, "scheduler-state.json"))
	if err != nil {
		_ = metricQueue.Close()
		return nil, nil, nil, [32]byte{}, errors.New("scheduler state store unavailable")
	}
	var scheduler *engine.Scheduler
	metricSink := engine.Sink(metricQueue)
	if alertProcessor != nil {
		metricSink = alerts.Sink{Next: metricSink, Processor: alertProcessor, StaleAfterFunc: func() time.Duration {
			if scheduler == nil {
				return 5 * time.Minute
			}
			return max(5*time.Minute, 2*scheduler.MaxTaskInterval())
		}}
	}
	scheduler = &engine.Scheduler{
		Tasks: tasks, Sink: metricSink, Workers: 4, Jitter: 2 * time.Second, StateStore: stateStore,
		OnResult: func(task engine.Task, at time.Time, collectionOK bool) {
			if alertProcessor != nil {
				if err := alertProcessor.CollectorResult(task.Target, task.ID, !collectionOK, at); err != nil {
					log.Print("collector incident journal write failed")
				}
			}
		},
	}
	return scheduler, alertProcessor, metricQueue, configVersion, nil
}

func quiesceScheduler(scheduler *engine.Scheduler) error {
	if scheduler == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := scheduler.Quiesce(ctx); err != nil {
		return fmt.Errorf("scheduler quiesce failed; planned handoff is not checkpointed: %w", err)
	}
	return nil
}

func runSchedulerAfterQueueDrain(ctx context.Context, queue *metricqueue.Queue, scheduler *engine.Scheduler, started chan<- struct{}) error {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for status := queue.Status(); status.PendingBatches > 0 || status.Uncertain; status = queue.Status() {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	runDone := make(chan error, 1)
	go func() { runDone <- scheduler.Run(ctx) }()
	for {
		select {
		case err := <-runDone:
			return err
		default:
		}
		if scheduler.IsRunning() {
			close(started)
			return <-runDone
		}
		select {
		case err := <-runDone:
			return err
		case <-ctx.Done():
			return <-runDone
		case <-ticker.C:
		}
	}
}

func watchConfigAfterSchedulerStart(ctx context.Context, started <-chan struct{}, path string, version [32]byte, reload func() error) {
	select {
	case <-ctx.Done():
		return
	case <-started:
	}
	watchConfigFromVersion(ctx, path, 2*time.Second, version, reload)
}

func shutdownAfterQueueDrain(scheduler *engine.Scheduler, started <-chan struct{}, shutdown func() error) error {
	if scheduler == nil {
		return shutdown()
	}
	select {
	case <-started:
		return shutdownAfterQuiesce(scheduler, shutdown)
	default:
		if scheduler.IsRunning() {
			return shutdownAfterQuiesce(scheduler, shutdown)
		}
		// No collection has started, so the prior checkpoint is already authoritative.
		return shutdown()
	}
}

func shutdownAfterQuiesce(scheduler *engine.Scheduler, shutdown func() error) error {
	quiesceErr := quiesceScheduler(scheduler)
	shutdownErr := shutdown()
	return errors.Join(shutdownErr, quiesceErr)
}

func serveControlServer(server *http.Server, listener net.Listener) <-chan error {
	done := make(chan error, 1)
	go func() {
		err := server.Serve(listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		done <- err
	}()
	return done
}

func superviseWorkers(ctx context.Context, workers ...<-chan error) (<-chan error, <-chan error) {
	active := make([]<-chan error, 0, len(workers))
	for _, worker := range workers {
		if worker != nil {
			active = append(active, worker)
		}
	}
	if len(active) == 0 {
		return nil, nil
	}
	failure := make(chan error, 1)
	done := make(chan error, 1)
	go func() {
		var first error
		results := make(chan error, len(active))
		for _, worker := range active {
			go func(worker <-chan error) {
				err, ok := <-worker
				if !ok {
					err = errors.New("worker result channel closed")
				} else if err == nil && ctx.Err() == nil {
					err = errors.New("worker stopped unexpectedly")
				}
				results <- err
			}(worker)
		}
		for range active {
			err := <-results
			if err != nil && first == nil {
				first = fmt.Errorf("background worker failed: %w", err)
				failure <- first
			}
		}
		done <- first
	}()
	return failure, done
}

func waitForStopOrWorkerFailure(stop <-chan os.Signal, workerFailure <-chan error) error {
	select {
	case <-stop:
		return nil
	case err := <-workerFailure:
		if err == nil {
			return errors.New("background worker stopped unexpectedly")
		}
		return err
	}
}

func buildTasks(inventory config.Inventory) ([]engine.Task, error) {
	registry := &engine.Registry{}
	if err := registry.Register("self", self.New()); err != nil {
		return nil, err
	}
	httpCollector, err := httpjson.FromInventory(inventory.Collectors)
	if err != nil {
		return nil, err
	}
	if err := registry.Register("http_json", httpCollector); err != nil {
		return nil, err
	}
	if err := registry.Register("http_html", httpCollector); err != nil {
		return nil, err
	}
	gpsdCollector, err := gpsd.FromInventory(inventory.Collectors)
	if err != nil {
		return nil, err
	}
	if err := registry.Register("gpsd", gpsdCollector); err != nil {
		return nil, err
	}
	snmpCollector, err := snmp.FromInventory(inventory.Collectors)
	if err != nil {
		return nil, err
	}
	if err := registry.Register("snmp_v2c", snmpCollector); err != nil {
		return nil, err
	}
	chronyCollector, err := chrony.FromInventory(inventory.Collectors)
	if err != nil {
		return nil, err
	}
	if err := registry.Register("chrony", chronyCollector); err != nil {
		return nil, err
	}
	tasks := make([]engine.Task, 0, len(inventory.Collectors))
	for _, definition := range inventory.Collectors {
		if !definition.IsEnabled() {
			continue
		}
		collector, ok := registry.Lookup(definition.Module)
		if !ok {
			return nil, fmt.Errorf("collector module %q is unavailable", definition.Module)
		}
		encoded, err := yaml.Marshal(definition)
		if err != nil {
			return nil, errors.New("collector configuration fingerprint unavailable")
		}
		fingerprint := sha256.Sum256(append(encoded, []byte("\x00"+os.Getenv(definition.TokenEnv)+"\x00"+os.Getenv(definition.CommunityEnv))...))
		tasks = append(tasks, engine.Task{ID: definition.ID, Target: definition.Target, Interval: time.Duration(definition.Interval), Timeout: time.Duration(definition.Timeout), Collector: collector, ConfigFingerprint: fmt.Sprintf("%x", fingerprint)})
	}
	return tasks, nil
}

// buildInitialTasks shares the reload builder so unchanged collectors retain
// the same fingerprint and scheduler deadlines across the first reload.
func buildInitialTasks(inventory config.Inventory) ([]engine.Task, error) {
	return buildTasks(inventory)
}

func reloadPollerConfig(ctx context.Context, path string, scheduler *engine.Scheduler, processor *alerts.Processor) error {
	inventory, err := loadInventory(path)
	if err != nil {
		return errors.New("configuration reload rejected: inventory is invalid or unavailable")
	}
	tasks, err := buildTasks(inventory)
	if err != nil {
		return errors.New("configuration reload rejected: collector configuration is invalid")
	}
	if len(inventory.AlertRules) > 0 && os.Getenv("HOMEMONITOR_DATA_DIR") == "" {
		return errors.New("configuration reload rejected: HOMEMONITOR_DATA_DIR is required for alert rules")
	}
	var commit func() error
	if processor != nil {
		commit = func() error { return processor.TryReloadRules(inventory.AlertRules) }
	}
	if err := scheduler.ReloadWith(ctx, tasks, commit); err != nil {
		return fmt.Errorf("configuration reload rejected: %w", err)
	}
	return nil
}

func watchConfigWithReady(ctx context.Context, path string, interval time.Duration, reload func() error, ready chan<- struct{}) {
	if interval <= 0 {
		return
	}
	observed, err := configFileVersion(path)
	if err != nil {
		log.Print("configuration watcher cannot stat inventory")
		return
	}
	watchConfigLoop(ctx, path, interval, observed, reload, ready)
}

func watchConfigFromVersion(ctx context.Context, path string, interval time.Duration, initialVersion [32]byte, reload func() error) {
	watchConfigLoop(ctx, path, interval, initialVersion, reload, nil)
}

func watchConfigLoop(ctx context.Context, path string, interval time.Duration, observed [32]byte, reload func() error, ready chan<- struct{}) {
	if interval <= 0 {
		return
	}
	if ready != nil {
		close(ready)
	}
	var failedVersion [32]byte
	statErrorLogged := false
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			version, err := configFileVersion(path)
			if err != nil {
				if !statErrorLogged {
					log.Print("configuration watcher cannot stat inventory")
					statErrorLogged = true
				}
				continue
			}
			statErrorLogged = false
			if version == observed {
				continue
			}
			if err := reload(); err != nil {
				if version != failedVersion {
					log.Print(err)
				}
				failedVersion = version
				continue
			}
			observed = version
			failedVersion = [32]byte{}
		}
	}
}

func configFileVersion(path string) ([32]byte, error) {
	if hasSymlinkAncestor(path) {
		return [32]byte{}, errors.New("inventory parent path is unsafe")
	}
	pathInfo, err := os.Lstat(path)
	if err != nil {
		return [32]byte{}, err
	}
	metadata := []byte(fmt.Sprintf("%d:%d:%d:", pathInfo.Mode(), pathInfo.Size(), pathInfo.ModTime().UnixNano()))
	if pathInfo.Mode()&os.ModeSymlink != 0 {
		link, err := os.Readlink(path)
		if err != nil {
			return [32]byte{}, err
		}
		return sha256.Sum256(append(metadata, []byte(link)...)), nil
	}
	if !pathInfo.Mode().IsRegular() {
		return sha256.Sum256(metadata), nil
	}
	file, err := openInventoryFile(path)
	if err != nil {
		return [32]byte{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !sameFileSnapshot(pathInfo, info) {
		if err == nil {
			err = errors.New("inventory changed while being inspected")
		}
		return [32]byte{}, err
	}
	data, err := io.ReadAll(io.LimitReader(file, (1<<20)+1))
	if err != nil {
		return [32]byte{}, err
	}
	afterInfo, err := file.Stat()
	if err != nil || !sameFileSnapshot(info, afterInfo) {
		if err == nil {
			err = errors.New("inventory changed while being inspected")
		}
		return [32]byte{}, err
	}
	return inventoryFileVersion(pathInfo, info, data), nil
}

func hasSymlinkAncestor(path string) bool {
	for current := filepath.Dir(filepath.Clean(path)); ; current = filepath.Dir(current) {
		info, err := os.Lstat(current)
		if err != nil || info.Mode()&os.ModeSymlink != 0 {
			return true
		}
		parent := filepath.Dir(current)
		if parent == current {
			return false
		}
	}
}

func inventoryFileVersion(pathInfo, fileInfo os.FileInfo, data []byte) [32]byte {
	metadata := []byte(fmt.Sprintf("%d:%d:%d:", pathInfo.Mode(), pathInfo.Size(), pathInfo.ModTime().UnixNano()))
	metadata = append(metadata, []byte(fmt.Sprintf("%d:%d:", fileInfo.Size(), fileInfo.ModTime().UnixNano()))...)
	return sha256.Sum256(append(metadata, data...))
}

func openInventoryFile(path string) (*os.File, error) {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), path)
	if file == nil {
		_ = syscall.Close(fd)
		return nil, errors.New("inventory file descriptor unavailable")
	}
	return file, nil
}

func shutdownService(server *http.Server, cancelScheduler context.CancelFunc, schedulerDone <-chan error, timeout time.Duration) error {
	return shutdownProcesses(server, nil, cancelScheduler, schedulerDone, timeout)
}

func shutdownProcesses(server, controlServer *http.Server, cancelScheduler context.CancelFunc, schedulerDone <-chan error, timeout time.Duration) error {
	if cancelScheduler != nil {
		cancelScheduler()
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	serverDone := make(chan error, 1)
	controlDone := make(chan error, 1)
	serverStopped, controlStopped, schedulerStopped := server == nil, controlServer == nil, schedulerDone == nil
	if server != nil {
		go func() { serverDone <- server.Shutdown(ctx) }()
	}
	if controlServer != nil {
		go func() { controlDone <- controlServer.Shutdown(ctx) }()
	}
	var schedulerErr, serverErr, controlErr error
	for !schedulerStopped || !serverStopped || !controlStopped {
		select {
		case err := <-schedulerDone:
			schedulerStopped = true
			schedulerErr = err
		case err := <-serverDone:
			serverStopped = true
			serverErr = err
		case err := <-controlDone:
			controlStopped = true
			controlErr = err
		case <-ctx.Done():
			if server != nil {
				_ = server.Close()
			}
			if controlServer != nil {
				_ = controlServer.Close()
			}
			return fmt.Errorf("shutdown deadline exceeded: %w", ctx.Err())
		}
	}
	if schedulerErr != nil {
		return fmt.Errorf("scheduler shutdown: %w", schedulerErr)
	}
	if serverErr != nil {
		return fmt.Errorf("HTTP shutdown: %w", serverErr)
	}
	if controlErr != nil {
		return fmt.Errorf("control shutdown: %w", controlErr)
	}
	return nil
}

func loadInventory(path string) (config.Inventory, error) {
	inventory, _, err := loadInventorySnapshot(path)
	return inventory, err
}

func loadInventorySnapshot(path string) (config.Inventory, [32]byte, error) {
	var inventory config.Inventory
	var version [32]byte
	if path != "" {
		if hasSymlinkAncestor(path) {
			return inventory, version, fmt.Errorf("collector inventory unavailable")
		}
		info, err := os.Lstat(path)
		if os.IsNotExist(err) {
			inventory = config.Inventory{Collectors: []config.Collector{defaultSelfCollector()}}
			version = sha256.Sum256([]byte("homemonitor-empty-inventory-v1"))
		} else if err != nil || !privateRegularInventory(info) {
			return inventory, version, fmt.Errorf("collector inventory unavailable")
		} else {
			file, err := openInventoryFile(path)
			if err != nil {
				return inventory, version, fmt.Errorf("collector inventory unavailable")
			}
			defer file.Close()
			openedInfo, err := file.Stat()
			if err != nil || !samePrivateInventoryFile(info, openedInfo) || !sameFileSnapshot(info, openedInfo) {
				return inventory, version, fmt.Errorf("collector inventory unavailable")
			}
			data, err := io.ReadAll(io.LimitReader(file, (1<<20)+1))
			if err != nil {
				return inventory, version, fmt.Errorf("collector inventory unavailable")
			}
			afterInfo, err := file.Stat()
			if err != nil || !samePrivateInventoryFile(openedInfo, afterInfo) || !sameFileSnapshot(openedInfo, afterInfo) {
				return inventory, version, fmt.Errorf("collector inventory changed while being read")
			}
			inventory, err = config.Load(bytes.NewReader(data))
			if err != nil {
				return inventory, version, fmt.Errorf("collector inventory is invalid")
			}
			version = inventoryFileVersion(info, openedInfo, data)
		}
	} else {
		inventory = config.Inventory{Collectors: []config.Collector{{ID: "self-process", Module: "self", Target: "home-monitor", Interval: config.Duration(30 * time.Second), Timeout: config.Duration(5 * time.Second)}}}
	}
	hasSelf := false
	for _, definition := range inventory.Collectors {
		if definition.Module == "self" {
			hasSelf = true
		}
	}
	if !hasSelf {
		inventory.Collectors = append(inventory.Collectors, config.Collector{ID: "self-process", Module: "self", Target: "home-monitor", Interval: config.Duration(30 * time.Second), Timeout: config.Duration(5 * time.Second)})
	}
	if err := inventory.Validate(); err != nil {
		return inventory, version, fmt.Errorf("collector inventory is invalid")
	}
	return inventory, version, nil
}

func privateRegularInventory(info os.FileInfo) bool {
	return info != nil && info.Mode().IsRegular() && info.Mode().Perm()&0077 == 0
}

func samePrivateInventoryFile(pathInfo, openedInfo os.FileInfo) bool {
	return privateRegularInventory(pathInfo) && privateRegularInventory(openedInfo) && os.SameFile(pathInfo, openedInfo)
}

func sameFileSnapshot(before, after os.FileInfo) bool {
	return before != nil && after != nil && os.SameFile(before, after) && before.Size() == after.Size() && before.Mode() == after.Mode() && before.ModTime().Equal(after.ModTime())
}
