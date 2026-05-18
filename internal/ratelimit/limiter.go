package ratelimit

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/dominik-matic/heimdallr/internal/metrics"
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
	name  string
	store Store
	limit int64
}

func NewLimiter(name string, store Store, limit int64) (*Limiter, error) {
	if name == "" {
		return nil, fmt.Errorf("name cannot be empty")
	}
	if store == nil {
		return nil, fmt.Errorf("store cannot be nil")
	}
	if limit < 1 {
		return nil, fmt.Errorf("limit must be at least 1")
	}
	return &Limiter{name: name, store: store, limit: limit}, nil
}

func (l *Limiter) Check(ctx context.Context, key string) (CheckResult, error) {
	start := time.Now()
	allowed, remaining, retryAfterMs, err := l.store.Consume(ctx, key)

	metrics.Duration.WithLabelValues(l.name).Observe(time.Since(start).Seconds())

	if err != nil {
		return CheckResult{}, err
	}

	metrics.Requests.WithLabelValues(l.name, strconv.FormatBool(allowed)).Inc()

	return CheckResult{
		Allowed:      allowed,
		Remaining:    remaining,
		Limit:        l.limit,
		RetryAfterMs: retryAfterMs,
	}, nil
}
