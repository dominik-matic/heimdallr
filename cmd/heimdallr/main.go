package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	pb "github.com/dominik-matic/heimdallr/api/proto/heimdallr/v1"
	"github.com/dominik-matic/heimdallr/internal/dispatcher"
	"github.com/dominik-matic/heimdallr/internal/grpcserver"
	"github.com/dominik-matic/heimdallr/internal/policy"
	"github.com/dominik-matic/heimdallr/internal/store/redisstore"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

const (
	Version           = "dev"
	defaultPort       = "50051"
	defaultPolicyPath = "./policy.yml"
	defaultBackend    = BackendMemory
	defaultGcInterval = time.Second
)

func main() {
	var (
		policyPath  = flag.String("policy", "", "path to policy YAML file")
		port        = flag.String("port", "", "port to run heimdallr on")
		backend     = flag.String("backend", "", "which backend to use, options: memory, redis")
		gcInterval  = flag.Duration("gcinterval", 0, "garbage collector interval, only relevant for memory backend")
		showVersion = flag.Bool("version", false, "print version and exit")
	)

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "heimdallr - distributed gRPC rate limiter\n\n")
		fmt.Fprintf(os.Stderr, "Usage:\n %s [flags]\n\nFlags:\n", os.Args[0])
		flag.PrintDefaults()
	}

	flag.Parse()

	if *showVersion {
		fmt.Printf("heimdallr %s\n", Version)
		os.Exit(0)
	}

	resolvedPort := *port
	if resolvedPort == "" {
		resolvedPort = os.Getenv("HEIMDALLR_PORT")
	}
	if resolvedPort == "" {
		resolvedPort = defaultPort
	}

	portInt, err := strconv.Atoi(resolvedPort)
	if err != nil || portInt < 1 || portInt > 65535 {
		log.Fatalf("invalid port %q: must be a number between 1 and 65535", resolvedPort)
	}

	resolvedPolicyPath := *policyPath
	if resolvedPolicyPath == "" {
		resolvedPolicyPath = os.Getenv("HEIMDALLR_POLICY_PATH")
	}
	if resolvedPolicyPath == "" {
		resolvedPolicyPath = defaultPolicyPath
	}

	resolvedBackend := *backend
	if resolvedBackend == "" {
		resolvedBackend = os.Getenv("HEIMDALLR_BACKEND")
	}
	if resolvedBackend == "" {
		resolvedBackend = string(defaultBackend)
	}

	switch Backend(resolvedBackend) {
	case BackendMemory, BackendRedis:
		// ok
	default:
		log.Fatalf("unknown backend %q (must be 'memory' or 'redis')", resolvedBackend)
	}

	resolvedGcInterval := *gcInterval
	if resolvedBackend == string(BackendMemory) {
		if resolvedGcInterval == 0 {
			envGcInterval := os.Getenv("HEIMDALLR_GC_INTERVAL")
			if envGcInterval != "" {
				var err error
				resolvedGcInterval, err = time.ParseDuration(envGcInterval)
				if err != nil {
					log.Fatalf("could not parse HEIMDALLR_GC_INTERVAL: %v", err)
				}
			}
		}
		if resolvedGcInterval == 0 {
			resolvedGcInterval = defaultGcInterval
		}
	}

	var client *redis.Client
	if resolvedBackend == string(BackendRedis) {
		redisURL := os.Getenv("HEIMDALLR_REDIS_URL")
		var err error
		client, err = redisstore.NewClient(context.Background(), redisstore.Config{URL: redisURL})
		if err != nil {
			log.Fatalf("redis client: %v", err)
		}
		defer client.Close()
	}

	opts := BuildOptions{
		Backend:     Backend(resolvedBackend),
		RedisClient: client,
		GCInterval:  resolvedGcInterval,
	}

	policies, err := policy.LoadFromFile(resolvedPolicyPath)
	if err != nil {
		log.Fatalf("loading policies from %q: %v", resolvedPolicyPath, err)
	}

	var entries []dispatcher.Entry
	for _, p := range policies {
		limiter, err := BuildLimiterFromPolicy(p, opts)
		if err != nil {
			log.Fatalf("building limiter for policy %q: %v", p.Name, err)
		}
		entries = append(entries, dispatcher.Entry{Policy: p, Limiter: limiter})
	}

	disp, err := dispatcher.NewDispatcher(entries)
	if err != nil {
		log.Fatalf("initializing dispatcher: %v", err)
	}
	server := grpcserver.NewServer(disp)

	listener, err := net.Listen("tcp", ":"+resolvedPort)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterRateLimiterServer(grpcServer, server)
	reflection.Register(grpcServer)

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		log.Println("shutting down...")
		grpcServer.GracefulStop()
	}()

	log.Printf("listening on %s", listener.Addr())
	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}
