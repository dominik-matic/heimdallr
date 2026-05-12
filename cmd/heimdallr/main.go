package main

import (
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
	"github.com/dominik-matic/heimdallr/internal/store/memorystore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	//store := memorystore.NewFixedWindowStore()
	//store, err := memorystore.NewTokenBucketStore(60, 0.5, time.Minute)
	//store, err := memorystore.NewSlidingLogStore(10, 10*time.Second, time.Minute)
	store, err := memorystore.NewSlidingCounterStore(10, 10*time.Second)
	if err != nil {
		log.Fatalf("could not instantiate store: %v", err)
	}
	//defer store.Close()

	//limiter, err := ratelimit.NewFixedWindowLimiter(store, 10, 10*time.Second)
	//limiter, err := ratelimit.NewTokenBucketLimiter(store, 60, 0.5)
	//limiter, err := ratelimit.NewSlidingLogLimiter(store, 10, 10*time.Second)
	limiter, err := ratelimit.NewSlidingCounterLimiter(store, 10, 10*time.Second)
	if err != nil {
		log.Fatalf("could not instantiate the limiter: %v", err)
	}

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
