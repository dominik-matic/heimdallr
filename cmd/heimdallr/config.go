package main

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"time"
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
