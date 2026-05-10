package ratelimit

import (
	"context"
	"fmt"
	"time"
)

type FixedWindowStore interface {
	Increment(ctx context.Context, key string, ttl time.Duration) (int64, error)
}

type FixedWindowLimiter struct {
	store  FixedWindowStore
	limit  int64
	window time.Duration
}

func NewFixedWindowLimiter(store FixedWindowStore, limit int64, window time.Duration) (*FixedWindowLimiter, error) {
	if store == nil {
		return nil, fmt.Errorf("store cannot be nil")
	}
	if limit <= 0 {
		return nil, fmt.Errorf("limit must be nonzero positive")
	}
	if window < time.Second {
		return nil, fmt.Errorf("window must be at least one second long")
	}
	return &FixedWindowLimiter{
		store:  store,
		limit:  limit,
		window: window,
	}, nil
}

func (l *FixedWindowLimiter) Check(ctx context.Context, key string) (CheckResult, error) {
	windowSeconds := int64(l.window.Seconds())
	now := time.Now().Unix()
	windowIdx := now / windowSeconds

	memoryKey := fmt.Sprintf("fw:%s:%d", key, windowIdx)

	count, err := l.store.Increment(ctx, memoryKey, l.window)
	if err != nil {
		return CheckResult{}, err
	}

	allowed := count <= l.limit
	remaining := max(0, l.limit-count)
	retryAfterMs := int64(0)
	if !allowed {
		retryAfterMs = (windowSeconds - (now % windowSeconds)) * 1000
	}

	return CheckResult{
		Allowed:      allowed,
		Remaining:    remaining,
		Limit:        l.limit,
		RetryAfterMs: retryAfterMs,
	}, nil
}

// force compiler to check that FixedWindowLimiter satisfies Limiter
var _ Limiter = (*FixedWindowLimiter)(nil)
