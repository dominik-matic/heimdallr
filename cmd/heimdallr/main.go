package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"

	pb "github.com/dominik-matic/heimdallr/api/proto/heimdallr/v1"
	"github.com/dominik-matic/heimdallr/internal/dispatcher"
	"github.com/dominik-matic/heimdallr/internal/grpcserver"
	"github.com/dominik-matic/heimdallr/internal/store/redisstore"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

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
	a := &app{
		Dispatcher:    disp,
		GRPCServer:    grpcServer,
		MetricsServer: metricsServer,
		PolicyPath:    cfg.PolicyPath,
		Opts:          opts,
	}
	go handleSignals(a)

	if err := watchPolicyFile(a); err != nil {
		log.Printf("could not set up policy watcher: %v (SIGHUP reload still works)", err)
	}

	log.Printf("listening on %s", listener.Addr())
	if err := grpcServer.Serve(listener); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}
