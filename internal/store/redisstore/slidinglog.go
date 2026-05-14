package redisstore

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"github.com/dominik-matic/heimdallr/internal/ratelimit"
	"github.com/redis/go-redis/v9"
)

//go:embed slidinglog.lua
var slidingLogScript string

type SlidingLogStore struct {
	client   *redis.Client
	logSize  int64
	windowMs int64
	script   *redis.Script
}

func NewSlidingLogStore(client *redis.Client, logSize int64, window time.Duration) (*SlidingLogStore, error) {
	if client == nil {
		return nil, fmt.Errorf("client cannot be nil")
	}
	if logSize < 1 {
		return nil, fmt.Errorf("logSize must be at least 1")
	}
	if window <= time.Millisecond {
		return nil, fmt.Errorf("window cannot be shorter than a millisecond")
	}
	return &SlidingLogStore{
		client:   client,
		logSize:  logSize,
		windowMs: int64(window.Milliseconds()),
		script:   redis.NewScript(slidingLogScript),
	}, nil
}

func (s *SlidingLogStore) TrimAndAdd(ctx context.Context, key string) (bool, int64, int64, error) {
	result, err := s.script.Run(
		ctx,
		s.client,
		[]string{key},
		s.logSize,
		s.windowMs,
	).Slice()
	if err != nil {
		return false, 0, 0, fmt.Errorf("sliding log script run failed: %w", err)
	}
	allowed := result[0].(int64) == 1
	remaining := result[1].(int64)
	retryAfterMs := result[2].(int64)
	return allowed, remaining, retryAfterMs, nil
}

var _ ratelimit.SlidingLogStore = (*SlidingLogStore)(nil)
