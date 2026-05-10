package grpcserver

import (
	"context"

	"github.com/dominik-matic/heimdallr/internal/ratelimit"

	pb "github.com/dominik-matic/heimdallr/api/proto/heimdallr/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	pb.UnimplementedRateLimiterServer
	limiter ratelimit.Limiter
}

func NewServer(limiter ratelimit.Limiter) *Server {
	return &Server{limiter: limiter}
}

func (s *Server) Check(ctx context.Context, req *pb.CheckRequest) (*pb.CheckResponse, error) {
	result, err := s.limiter.Check(ctx, req.Key)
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
