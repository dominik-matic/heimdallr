package ratelimit

import (
	"context"
	"fmt"
)

type CheckResult struct {
	Allowed      bool
	Remaining    int64
	Limit        int64
	RetryAfterMs int64
}

type Store interface {
	Consume(ctx context.Context, key string) (bool, int64, int64, error)
}

// Limiter is a thin facade in front of a Store, mainly here so we could
// potentially add middlewares later, like an observability layer or
// something like that.
type Limiter struct {
	store Store
	limit int64
}

func NewLimiter(store Store, limit int64) (*Limiter, error) {
	if store == nil {
		return nil, fmt.Errorf("store cannot be nil")
	}
	if limit < 1 {
		return nil, fmt.Errorf("limit must be at least 1")
	}
	return &Limiter{store: store, limit: limit}, nil
}

func (l *Limiter) Check(ctx context.Context, key string) (CheckResult, error) {
	allowed, remaining, retryAfterMs, err := l.store.Consume(ctx, key)
	if err != nil {
		return CheckResult{}, err
	}
	return CheckResult{
		Allowed:      allowed,
		Remaining:    remaining,
		Limit:        l.limit,
		RetryAfterMs: retryAfterMs,
	}, nil
}
