package main

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	pb "github.com/dominik-matic/heimdallr/api/proto/heimdallr/v1"
	"github.com/dominik-matic/heimdallr/internal/dispatcher"
	"github.com/dominik-matic/heimdallr/internal/grpcserver"
	"github.com/dominik-matic/heimdallr/internal/ratelimit"
	"github.com/dominik-matic/heimdallr/internal/store/redisstore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {

	ctx := context.Background()

	backend := os.Getenv("HEIMDALLR_BACKEND")

	var fwStore ratelimit.FixedWindowStore
	//var tbStore ratelimit.TokenBucketStore
	//var slStore ratelimit.SlidingLogStore
	//var scStore ratelimit.SlidingCounterStore

	switch backend {
	case "redis":
		redisURL := os.Getenv("HEIMDALLR_REDIS_URL")
		client, err := redisstore.NewClient(ctx, redisstore.Config{URL: redisURL})
		if err != nil {
			log.Fatalf("redis client: %v", err)
		}
		defer client.Close()
		fwStore, err = redisstore.NewFixedWindowStore(client, 10, 10*time.Second)
		//if err != nil {
		//			log.Fatalf("redis fixed window store: %v", err)
		//}
		//tbStore, err = redisstore.NewTokenBucketStore(client, 10, 1)
		//if err != nil {
		//	log.Fatalf("redis token bucket store: %v", err)
		//}
		//slStore, err = redisstore.NewSlidingLogStore(client, 10, 10*time.Second)
		//scStore, err = redisstore.NewSlidingCounterStore(client, 10, 10*time.Second)
	case "memory", "":
		//fwStore = memorystore.NewFixedWindowStore()
		//store, err := memorystore.NewTokenBucketStore(60, 0.5, time.Minute)
		//store, err := memorystore.NewSlidingLogStore(10, 10*time.Second, time.Minute)
		//store, err := memorystore.NewSlidingCounterStore(10, 10*time.Second)
		//defer store.Close()
		//if err != nil {
		//	log.Fatalf("could not instantiate store: %v", err)
		//}
	default:
		log.Fatalf("unkown backend %q", backend)
	}

	limiter, err := ratelimit.NewFixedWindowLimiter(fwStore, 10, 10*time.Second)
	//limiter, err := ratelimit.NewTokenBucketLimiter(tbStore, 10, 1)
	//limiter, err := ratelimit.NewSlidingLogLimiter(slStore, 10, 10*time.Second)
	//limiter, err := ratelimit.NewSlidingCounterLimiter(scStore, 10, 10*time.Second)
	//if err != nil {
	//	log.Fatalf("could not instantiate the limiter: %v", err)
	//}

	disp := dispatcher.NewDispatcher(limiter)
	server := grpcserver.NewServer(disp)

	listener, err := net.Listen("tcp", ":50051")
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
