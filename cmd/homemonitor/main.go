package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/Boym323/HomeMonitor/internal/api"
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
	apiHandler := api.Handler{Store: victoria.Client{BaseURL: vmURL}}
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		log.Printf("graceful shutdown failed: %v", err)
	}
}
