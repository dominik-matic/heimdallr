package ratelimit

import (
	"context"
	"fmt"
	"time"
)

type TokenBucketStore interface {
	RefillAndConsume(ctx context.Context, key string, now time.Time) (bool, float64, int64, error)
}

type TokenBucketLimiter struct {
	store      TokenBucketStore
	maxTokens  int64
	refillRate float64 // don't need it now, but could be useful for logging
}

func NewTokenBucketLimiter(store TokenBucketStore, maxTokens int64, refillRate float64) (*TokenBucketLimiter, error) {
	if store == nil {
		return nil, fmt.Errorf("store cannot be nil")
	}
	if maxTokens < 1 {
		return nil, fmt.Errorf("maxTokens must be at least 1")
	}
	if refillRate <= 0 {
		return nil, fmt.Errorf("refillRate must be > 0")
	}
	return &TokenBucketLimiter{
		store:      store,
		maxTokens:  maxTokens,
		refillRate: refillRate,
	}, nil
}

func (l *TokenBucketLimiter) Check(ctx context.Context, key string) (CheckResult, error) {
	storeKey := fmt.Sprintf("tb:%s", key)
	allowed, remaining, retryAfterMs, err := l.store.RefillAndConsume(ctx, storeKey, time.Now())
	if err != nil {
		return CheckResult{}, err
	}
	return CheckResult{
		Allowed:      allowed,
		Remaining:    int64(remaining),
		Limit:        l.maxTokens,
		RetryAfterMs: retryAfterMs,
	}, nil
}

var _ Limiter = (*TokenBucketLimiter)(nil)
