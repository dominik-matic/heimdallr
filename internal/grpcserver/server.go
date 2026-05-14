package grpcserver

import (
	"context"

	"github.com/dominik-matic/heimdallr/internal/dispatcher"

	pb "github.com/dominik-matic/heimdallr/api/proto/heimdallr/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	pb.UnimplementedRateLimiterServer
	dispatcher *dispatcher.Dispatcher
}

func NewServer(disp *dispatcher.Dispatcher) *Server {
	return &Server{dispatcher: disp}
}

func (s *Server) Check(ctx context.Context, req *pb.CheckRequest) (*pb.CheckResponse, error) {
	result, err := s.dispatcher.Check(ctx, req.Key)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &pb.CheckResponse{
		Allowed:      result.Allowed,
		Remaining:    result.Remaining,
		Limit:        result.Limit,
		RetryAfterMs: result.RetryAfterMs,
	}, nil
}
