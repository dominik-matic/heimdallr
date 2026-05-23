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

	"github.com/dominik-matic/heimdallr/internal/dispatcher"
	"github.com/fsnotify/fsnotify"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
)

type app struct {
	Dispatcher *dispatcher.Dispatcher
	GRPCServer *grpc.Server
	OpsServer  *http.Server
	PolicyPath string
	Opts       BuildOptions
}

func reloadPolicies(a *app) {
	entries, err := loadAndBuildEntries(a.PolicyPath, a.Opts)
	if err != nil {
		log.Printf("reload failed (keeping current config): %v", err)
		return
	}
	old, err := a.Dispatcher.Reload(entries)
	if err != nil {
		log.Printf("dispatcher reload failed: %v", err)
		return
	}
	for _, e := range old {
		e.Limiter.Close()
	}
	log.Println("policies reloaded")
}

func handleSignals(a *app) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	for sig := range sigCh {
		switch sig {
		case syscall.SIGHUP:
			reloadPolicies(a)
		case syscall.SIGINT, syscall.SIGTERM:
			log.Println("shutting down...")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := a.OpsServer.Shutdown(ctx); err != nil {
				log.Printf("ops server shutdown error: %v", err)
			}
			a.GRPCServer.GracefulStop()
			return
		}
	}
}

func serveOps(port string) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok\n"))
	})
	server := &http.Server{
		Addr:    ":" + port,
		Handler: mux,
	}
	go func() {
		log.Printf("ops endpoints listening on %s", server.Addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("ops server stopped: %v", err)
		}
	}()
	return server
}

func watchPolicyFile(a *app) error {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return fmt.Errorf("creating watcher: %w", err)
	}

	dir := filepath.Dir(a.PolicyPath)
	if err := watcher.Add(dir); err != nil {
		watcher.Close()
		return fmt.Errorf("watching directory %q, %w", dir, err)
	}

	go func() {
		defer watcher.Close()

		targetName := filepath.Base(a.PolicyPath)
		var debounce <-chan time.Time

		for {
			select {
			case event, ok := <-watcher.Events:
				if !ok {
					return // channel closed
				}
				if filepath.Base(event.Name) != targetName {
					continue // ignore changes made to files other than policy file
				}
				if event.Op&(fsnotify.Write|fsnotify.Create|fsnotify.Rename|fsnotify.Chmod) != 0 {
					debounce = time.After(100 * time.Millisecond)
				}
			case <-debounce:
				debounce = nil
				log.Println("policy file changed, reloading...")
				reloadPolicies(a)

			case err, ok := <-watcher.Errors:
				if !ok {
					return // channel closed
				}
				log.Printf("fsnotify error: %v", err)
			}
		}
	}()
	return nil
}
