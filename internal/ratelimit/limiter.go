package ratelimit

type CheckResult struct {
	Allowed      bool
	Remaining    int64
	Limit        int64
	RetryAfterMs int64
}
