package ratelimit

import (
	"context"
	"fmt"
	"time"
)

type SlidingLogStore interface {
	TrimAndAdd(ctx context.Context, key string, now time.Time) (bool, int64, int64, error)
}

type SlidingLogLimiter struct {
	store   SlidingLogStore
	logSize int64
	window  time.Duration
}

func NewSlidingLogLimiter(store SlidingLogStore, logSize int64, window time.Duration) (*SlidingLogLimiter, error) {
	if store == nil {
		return nil, fmt.Errorf("store cannot be nil")
	}
	if logSize < 1 {
		return nil, fmt.Errorf("logSize must be at least 1")
	}
	if window <= time.Millisecond {
		return nil, fmt.Errorf("window cannot be shorter than a millisecond")
	}
	return &SlidingLogLimiter{
		store:   store,
		logSize: logSize,
		window:  window,
	}, nil
}

func (s *SlidingLogLimiter) Check(ctx context.Context, key string) (CheckResult, error) {
	storeKey := fmt.Sprintf("sl:%s", key)
	allowed, remaining, retryAfterMs, err := s.store.TrimAndAdd(ctx, storeKey, time.Now())
	if err != nil {
		return CheckResult{}, err
	}
	return CheckResult{
		Allowed:      allowed,
		Remaining:    remaining,
		Limit:        s.logSize,
		RetryAfterMs: retryAfterMs,
	}, nil
}

var _ Limiter = (*SlidingLogLimiter)(nil)
