package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	pb "github.com/dominik-matic/heimdallr/api/proto/heimdallr/v1"
	"github.com/dominik-matic/heimdallr/internal/dispatcher"
	"github.com/dominik-matic/heimdallr/internal/grpcserver"
	"github.com/dominik-matic/heimdallr/internal/store/redisstore"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

var Version = "dev"

const (
	defaultPort        = "50051"
	defaultMetricsPort = "9090"
	defaultPolicyPath  = "./policy.yml"
	defaultBackend     = BackendMemory
	defaultGcInterval  = time.Second
)

type Config struct {
	ShowVersion bool
	PolicyPath  string
	Port        string
	MetricsPort string
	Backend     Backend
	GCInterval  time.Duration
	RedisURL    string
}

func resolveString(cliVal, envVarName, defaultVal string) string {
	if cliVal != "" {
		return cliVal
	}
	if v := os.Getenv(envVarName); v != "" {
		return v
	}
	return defaultVal
}

func resolveDuration(cliVal time.Duration, envVarName string, defaultVal time.Duration) (time.Duration, error) {
	if cliVal != 0 {
		return cliVal, nil
	}
	if v := os.Getenv(envVarName); v != "" {
		return time.ParseDuration(v)
	}
	return defaultVal, nil
}

func validatePort(port string) error {
	p, err := strconv.Atoi(port)
	if err != nil {
		return fmt.Errorf("port must be a number: %w", err)
	}
	if p < 1 || p > 65535 {
		return fmt.Errorf("port must be between 1 and 65535")
	}

	return nil
}

func resolveConfig() (*Config, error) {
	var (
		policyPath  = flag.String("policy", "", "path to policy YAML file")
		port        = flag.String("port", "", "port to run heimdallr on")
		metricsPort = flag.String("metricsport", "", "port for the Prometheus metrics endpoint")
		backend     = flag.String("backend", "", "which backend to use, options: memory, redis")
		redisURL    = flag.String("redisurl", "", "redis URL")
		gcInterval  = flag.Duration("gcinterval", 0, "garbage collector interval, only relevant for memory backend")
		showVersion = flag.Bool("version", false, "print version and exit")
	)

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "heimdallr - distributed gRPC rate limiter\n\n")
		fmt.Fprintf(os.Stderr, "Usage:\n %s [flags]\n\nFlags:\n", os.Args[0])
		flag.PrintDefaults()
	}

	flag.Parse()

	resolvedPort := resolveString(*port, "HEIMDALLR_PORT", defaultPort)
	if err := validatePort(resolvedPort); err != nil {
		return nil, fmt.Errorf("port %q: %w", resolvedPort, err)
	}

	resolvedMetricsPort := resolveString(*metricsPort, "HEIMDALLR_METRICS_PORT", defaultMetricsPort)
	if err := validatePort(resolvedMetricsPort); err != nil {
		return nil, fmt.Errorf("metrics port %q: %w", resolvedMetricsPort, err)
	}

	resolvedPolicyPath := resolveString(*policyPath, "HEIMDALLR_POLICY_PATH", defaultPolicyPath)
	resolvedBackend := resolveString(*backend, "HEIMDALLR_BACKEND", string(defaultBackend))

	var resolvedGcInterval time.Duration
	var resolvedRedisURL string
	switch Backend(resolvedBackend) {
	case BackendMemory:
		var err error
		resolvedGcInterval, err = resolveDuration(*gcInterval, "HEIMDALLR_GC_INTERVAL", defaultGcInterval)
		if err != nil {
			return nil, fmt.Errorf("HEIMDALLR_GC_INTERVAL: %w", err)
		}
	case BackendRedis:
		resolvedRedisURL = resolveString(*redisURL, "HEIMDALLR_REDIS_URL", "")
	default:
		return nil, fmt.Errorf("unknown backend %q (must be 'memory' or 'redis')", resolvedBackend)
	}

	return &Config{
		ShowVersion: *showVersion,
		PolicyPath:  resolvedPolicyPath,
		Port:        resolvedPort,
		MetricsPort: resolvedMetricsPort,
		Backend:     Backend(resolvedBackend),
		GCInterval:  resolvedGcInterval,
		RedisURL:    resolvedRedisURL,
	}, nil
}

func handleSignals(disp *dispatcher.Dispatcher, grpcServer *grpc.Server, metricsServer *http.Server, policyPath string, opts BuildOptions) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	for sig := range sigCh {
		switch sig {
		case syscall.SIGHUP:
			entries, err := loadAndBuildEntries(policyPath, opts)
			if err != nil {
				log.Printf("reload failed (keeping current config): %v", err)
				continue
			}
			if err := disp.Reload(entries); err != nil {
				log.Printf("dispatcher reload failed: %v", err)
				continue
			}
			log.Println("policies reloaded")
		case syscall.SIGINT, syscall.SIGTERM:
			log.Println("shutting down...")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := metricsServer.Shutdown(ctx); err != nil {
				log.Printf("metrics server shutdown error: %v", err)
			}
			grpcServer.GracefulStop()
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

func main() {
	cfg, err := resolveConfig()
	if err != nil {
		log.Fatalf("resolving config: %v", err)
	}

	if cfg.ShowVersion {
		fmt.Printf("heimdallr %s\n", Version)
		os.Exit(0)
	}

	var client *redis.Client
	if cfg.Backend == BackendRedis {
		var err error
		client, err = redisstore.NewClient(context.Background(), redisstore.Config{URL: cfg.RedisURL})
		if err != nil {
			log.Fatalf("redis client: %v", err)
		}
		defer client.Close()
	}

	opts := BuildOptions{
		Backend:     cfg.Backend,
		RedisClient: client,
		GCInterval:  cfg.GCInterval,
	}

	entries, err := loadAndBuildEntries(cfg.PolicyPath, opts)
	if err != nil {
		log.Fatalf("load and build entries: %v", err)
	}

	disp, err := dispatcher.NewDispatcher(entries)
	if err != nil {
		log.Fatalf("initializing dispatcher: %v", err)
	}
	server := grpcserver.NewServer(disp)

	listener, err := net.Listen("tcp", ":"+cfg.Port)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterRateLimiterServer(grpcServer, server)
	reflection.Register(grpcServer)

	metricsServer := serveMetrics(cfg.MetricsPort)
	go handleSignals(disp, grpcServer, metricsServer, cfg.PolicyPath, opts)

	log.Printf("listening on %s", listener.Addr())
	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}
