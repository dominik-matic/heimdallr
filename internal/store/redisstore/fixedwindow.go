package redisstore

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"github.com/dominik-matic/heimdallr/internal/ratelimit"
	"github.com/redis/go-redis/v9"
)

//go:embed fixedwindow.lua
var fixedWindowScript string

type FixedWindowStore struct {
	client        *redis.Client
	windowSeconds int64
	script        *redis.Script
}

func NewFixedWindowStore(client *redis.Client, window time.Duration) (*FixedWindowStore, error) {
	if client == nil {
		return nil, fmt.Errorf("client cannot be nil")
	}
	if window < time.Second {
		return nil, fmt.Errorf("window must be at least one second long")
	}
	return &FixedWindowStore{
		client:        client,
		windowSeconds: int64(window.Seconds()),
		script:        redis.NewScript(fixedWindowScript),
	}, nil
}

func (f *FixedWindowStore) Increment(ctx context.Context, key string, windowIdx int64) (int64, error) {
	count, err := f.script.Run(
		ctx,
		f.client,
		[]string{key},
		f.windowSeconds,
		windowIdx,
	).Int64()

	if err != nil {
		return 0, fmt.Errorf("fixed window script run failed: %w", err)
	}

	return count, nil
}

var _ ratelimit.FixedWindowStore = (*FixedWindowStore)(nil)
