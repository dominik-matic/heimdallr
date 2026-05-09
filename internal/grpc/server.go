package grpc

import (
	"context"

	"github.com/dominik-matic/heimdallr/internal/service"

	pb "github.com/dominik-matic/heimdallr/api/proto/heimdallr/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	limiter *service.Limiter
}

func (s *Server) Check(ctx context.Context, req *pb.CheckRequest) (*pb.CheckResponse, error) {
	allowed, remaining, limit, retry_after_ms, err := s.limiter.Check(ctx, req.Key)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &pb.CheckResponse{
		Allowed:      allowed,
		Remaining:    remaining,
		Limit:        limit,
		RetryAfterMs: retry_after_ms,
	}, nil
}
