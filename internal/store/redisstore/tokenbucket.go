package redisstore

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/dominik-matic/heimdallr/internal/ratelimit"
	"github.com/redis/go-redis/v9"
)

//go:embed tokenbucket.lua
var tokenBucketScript string

type TokenBucketStore struct {
	client     *redis.Client
	maxTokens  int64
	refillRate float64
	script     *redis.Script
}

func NewTokenBucketStore(client *redis.Client, maxTokens int64, refillRate float64) (*TokenBucketStore, error) {
	if client == nil {
		return nil, fmt.Errorf("client cannot be nil")
	}
	if maxTokens < 1 {
		return nil, fmt.Errorf("maxTokens must be >= 1")
	}
	if refillRate <= 0 {
		return nil, fmt.Errorf("refillRate must be > 0")
	}
	return &TokenBucketStore{
		client:     client,
		maxTokens:  maxTokens,
		refillRate: refillRate,
		script:     redis.NewScript(tokenBucketScript),
	}, nil
}

func (t *TokenBucketStore) RefillAndConsume(ctx context.Context, key string) (bool, int64, int64, error) {
	result, err := t.script.Run(
		ctx,
		t.client,
		[]string{key},
		t.maxTokens,
		t.refillRate,
	).Slice()
	if err != nil {
		return false, 0, 0, fmt.Errorf("token bucket script run failed: %w", err)
	}
	allowed := result[0].(int64) == 1
	remaining := result[1].(int64)
	retryAfterMs := result[2].(int64)
	return allowed, remaining, retryAfterMs, nil
}

var _ ratelimit.TokenBucketStore = (*TokenBucketStore)(nil)
