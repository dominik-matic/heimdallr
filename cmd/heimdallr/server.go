package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dominik-matic/heimdallr/internal/dispatcher"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
)

type app struct {
	Dispatcher    *dispatcher.Dispatcher
	GRPCServer    *grpc.Server
	MetricsServer *http.Server
	PolicyPath    string
	Opts          BuildOptions
}

func handleSignals(a *app) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	for sig := range sigCh {
		switch sig {
		case syscall.SIGHUP:
			entries, err := loadAndBuildEntries(a.PolicyPath, a.Opts)
			if err != nil {
				log.Printf("reload failed (keeping current config): %v", err)
				continue
			}
			if err := a.Dispatcher.Reload(entries); err != nil {
				log.Printf("dispatcher reload failed: %v", err)
				continue
			}
			log.Println("policies reloaded")
		case syscall.SIGINT, syscall.SIGTERM:
			log.Println("shutting down...")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := a.MetricsServer.Shutdown(ctx); err != nil {
				log.Printf("metrics server shutdown error: %v", err)
			}
			a.GRPCServer.GracefulStop()
			return
		}
	}
}

func serveMetrics(port string) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	server := &http.Server{
		Addr:    ":" + port,
		Handler: mux,
	}
	go func() {
		log.Printf("metrics listening on %s", server.Addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("metrics server stopped: %v", err)
		}
	}()
	return server
}
