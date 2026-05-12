package ratelimit

import (
	"context"
	"fmt"
	"time"
)

type SlidingCounterStore interface {
	RollAndIncrement(ctx context.Context, key string, now time.Time) (bool, int64, int64, error)
}

type SlidingCounterLimiter struct {
	store  SlidingCounterStore
	limit  int64
	window time.Duration
}

func NewSlidingCounterLimiter(store SlidingCounterStore, limit int64, window time.Duration) (*SlidingCounterLimiter, error) {
	if store == nil {
		return nil, fmt.Errorf("store cannot be nil")
	}
	if limit <= 0 {
		return nil, fmt.Errorf("limit must be nonzero positive")
	}
	if window < time.Second {
		return nil, fmt.Errorf("window must be at least one second long")
	}
	return &SlidingCounterLimiter{
		store:  store,
		limit:  limit,
		window: window,
	}, nil
}

func (s *SlidingCounterLimiter) Check(ctx context.Context, key string) (CheckResult, error) {
	now := time.Now()
	storeKey := fmt.Sprintf("sc:%s", key)

	allowed, remaining, retryAfterMs, err := s.store.RollAndIncrement(ctx, storeKey, now)
	if err != nil {
		return CheckResult{}, err
	}

	return CheckResult{
		Allowed:      allowed,
		Remaining:    remaining,
		Limit:        s.limit,
		RetryAfterMs: retryAfterMs,
	}, nil
}

var _ Limiter = (*SlidingCounterLimiter)(nil)
