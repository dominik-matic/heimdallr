package redisstore

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"github.com/dominik-matic/heimdallr/internal/ratelimit"
	"github.com/redis/go-redis/v9"
)

//go:embed slidingcounter.lua
var slidingCounterScript string

type SlidingCounterStore struct {
	client        *redis.Client
	limit         int64
	windowSeconds int64
	script        *redis.Script
}

func NewSlidingCounterStore(client *redis.Client, limit int64, window time.Duration) (*SlidingCounterStore, error) {
	if client == nil {
		return nil, fmt.Errorf("client cannot be nil")
	}
	if limit < 1 {
		return nil, fmt.Errorf("limit must be at least 1")
	}
	if window < time.Second {
		return nil, fmt.Errorf("window must be at least 1 second long")
	}
	return &SlidingCounterStore{
		client:        client,
		limit:         limit,
		windowSeconds: int64(window.Seconds()),
		script:        redis.NewScript(slidingCounterScript),
	}, nil
}

func (s *SlidingCounterStore) RollAndIncrement(ctx context.Context, key string) (bool, int64, int64, error) {
	result, err := s.script.Run(
		ctx,
		s.client,
		[]string{key},
		s.limit,
		s.windowSeconds,
	).Slice()
	if err != nil {
		return false, 0, 0, fmt.Errorf("sliding counter script run failed: %w", err)
	}
	allowed := result[0].(int64) == 1
	remaining := result[1].(int64)
	retryAfterMs := result[2].(int64)
	return allowed, remaining, retryAfterMs, nil
}

var _ ratelimit.SlidingCounterStore = (*SlidingCounterStore)(nil)
