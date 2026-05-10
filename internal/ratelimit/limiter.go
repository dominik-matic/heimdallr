package ratelimit

import "context"

type CheckResult struct {
	Allowed      bool
	Remaining    int64
	Limit        int64
	RetryAfterMs int64
}

type Limiter interface {
	Check(ctx context.Context, key string) (CheckResult, error)
}
