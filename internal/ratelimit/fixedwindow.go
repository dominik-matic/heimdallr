package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/dominik-matic/heimdallr/internal/clock"
)

type FixedWindowStore interface {
	Increment(ctx context.Context, key string, windowIdx int64) (int64, error)
}

type FixedWindowLimiter struct {
	store  FixedWindowStore
	limit  int64
	window time.Duration
	clock  clock.Clock
}

func NewFixedWindowLimiter(store FixedWindowStore, limit int64, window time.Duration) (*FixedWindowLimiter, error) {
	return newFixedWindowLimiterWithClock(store, limit, window, clock.New())
}

func newFixedWindowLimiterWithClock(store FixedWindowStore, limit int64, window time.Duration, clk clock.Clock) (*FixedWindowLimiter, error) {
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
		clock:  clk,
	}, nil
}

func (l *FixedWindowLimiter) Check(ctx context.Context, key string) (CheckResult, error) {
	windowSeconds := int64(l.window.Seconds())
	now := l.clock.Now().Unix()
	windowIdx := now / windowSeconds

	storeKey := fmt.Sprintf("fw:%s", key)

	count, err := l.store.Increment(ctx, storeKey, windowIdx)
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
