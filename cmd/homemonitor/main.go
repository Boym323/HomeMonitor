package main

import (
	"context"
	"fmt"
	"log"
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
	"github.com/Boym323/HomeMonitor/internal/engine"
	"github.com/Boym323/HomeMonitor/internal/victoria"
)

func main() {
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
	inventory, err := loadInventory(os.Getenv("HOMEMONITOR_CONFIG"))
	if err != nil {
		log.Fatal(err)
	}
	var alertProcessor *alerts.Processor
	dataDir := os.Getenv("HOMEMONITOR_DATA_DIR")
	if len(inventory.AlertRules) > 0 && dataDir == "" {
		log.Fatal("HOMEMONITOR_DATA_DIR is required when alert rules are configured")
	}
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
	registry := &engine.Registry{}
	if err := registry.Register("self", self.New()); err != nil {
		log.Fatal(err)
	}
	httpCollector, err := httpjson.FromInventory(inventory.Collectors)
	if err != nil {
		log.Fatal(err)
	}
	if err := registry.Register("http_json", httpCollector); err != nil {
		log.Fatal(err)
	}
	if err := registry.Register("http_html", httpCollector); err != nil {
		log.Fatal(err)
	}
	gpsdCollector, err := gpsd.FromInventory(inventory.Collectors)
	if err != nil {
		log.Fatal(err)
	}
	if err := registry.Register("gpsd", gpsdCollector); err != nil {
		log.Fatal(err)
	}
	snmpCollector, err := snmp.FromInventory(inventory.Collectors)
	if err != nil {
		log.Fatal(err)
	}
	if err := registry.Register("snmp_v2c", snmpCollector); err != nil {
		log.Fatal(err)
	}
	chronyCollector, err := chrony.FromInventory(inventory.Collectors)
	if err != nil {
		log.Fatal(err)
	}
	if err := registry.Register("chrony", chronyCollector); err != nil {
		log.Fatal(err)
	}
	tasks := make([]engine.Task, 0, len(inventory.Collectors))
	for _, definition := range inventory.Collectors {
		collector, ok := registry.Lookup(definition.Module)
		if !ok {
			log.Fatal(fmt.Errorf("collector module %q is unavailable", definition.Module))
		}
		tasks = append(tasks, engine.Task{ID: definition.ID, Target: definition.Target, Interval: time.Duration(definition.Interval), Timeout: time.Duration(definition.Timeout), Collector: collector})
	}
	metricSink := engine.Sink(victoria.Client{BaseURL: vmURL})
	if len(inventory.AlertRules) > 0 {
		staleAfter := 5 * time.Minute
		for _, task := range tasks {
			if interval := 2 * task.Interval; interval > staleAfter {
				staleAfter = interval
			}
		}
		metricSink = alerts.Sink{Next: metricSink, Processor: alertProcessor, StaleAfter: staleAfter}
	}
	scheduler := &engine.Scheduler{
		Tasks: tasks, Sink: metricSink, Workers: 4, Jitter: 2 * time.Second,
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
	go func() {
		err := scheduler.Run(runCtx)
		schedulerDone <- err
		if err != nil {
			log.Printf("collector scheduler stopped: %v", err)
		}
	}()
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
		Store:           victoria.Client{BaseURL: vmURL},
		CollectorStatus: func() any { return scheduler.Status() },
		DeviceStatus:    func() any { return scheduler.DeviceStatuses(time.Now()) },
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
		Handler:           mux,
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
	<-stop
	if err := shutdownService(server, cancelRun, schedulerDone, 10*time.Second); err != nil {
		log.Printf("graceful shutdown failed: %v", err)
	}
}

func shutdownService(server *http.Server, cancelScheduler context.CancelFunc, schedulerDone <-chan error, timeout time.Duration) error {
	cancelScheduler()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Shutdown(ctx) }()
	schedulerStopped, serverStopped := false, false
	var schedulerErr, serverErr error
	for !schedulerStopped || !serverStopped {
		select {
		case err := <-schedulerDone:
			schedulerStopped = true
			schedulerErr = err
		case err := <-serverDone:
			serverStopped = true
			serverErr = err
		case <-ctx.Done():
			_ = server.Close()
			return fmt.Errorf("shutdown deadline exceeded: %w", ctx.Err())
		}
	}
	if schedulerErr != nil {
		return fmt.Errorf("scheduler shutdown: %w", schedulerErr)
	}
	if serverErr != nil {
		return fmt.Errorf("HTTP shutdown: %w", serverErr)
	}
	return nil
}

func loadInventory(path string) (config.Inventory, error) {
	var inventory config.Inventory
	if path != "" {
		file, err := os.Open(path)
		if err != nil {
			return inventory, fmt.Errorf("collector inventory unavailable")
		}
		defer file.Close()
		inventory, err = config.Load(file)
		if err != nil {
			return inventory, fmt.Errorf("collector inventory is invalid")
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
		return inventory, fmt.Errorf("collector inventory is invalid")
	}
	return inventory, nil
}
