package main

import (
	"testing"
	"time"

	"github.com/dominik-matic/heimdallr/internal/policy"
)

func memOpts() BuildOptions {
	return BuildOptions{Backend: BackendMemory, GCInterval: time.Hour}
}

func TestBuildLimiter_FixedWindow_Memory(t *testing.T) {
	p := policy.Policy{
		Name:      "users",
		Match:     "user:*",
		Algorithm: "fixed_window",
		FixedWindow: &policy.FixedWindowParams{
			Limit:  100,
			Window: policy.Duration(time.Minute),
		},
	}
	lim, err := buildLimiterFromPolicy(p, memOpts())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if lim == nil {
		t.Fatalf("expected non-nil limiter")
	}
}

func TestBuildLimiter_TokenBucket_Memory(t *testing.T) {
	p := policy.Policy{
		Name:      "orgs",
		Match:     "org:*",
		Algorithm: "token_bucket",
		TokenBucket: &policy.TokenBucketParams{
			Limit:      50,
			RefillRate: 1.5,
		},
	}
	lim, err := buildLimiterFromPolicy(p, memOpts())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if lim == nil {
		t.Fatalf("expected non-nil limiter")
	}
}

func TestBuildLimiter_SlidingLog_Memory(t *testing.T) {
	p := policy.Policy{
		Name:      "logs",
		Match:     "log:*",
		Algorithm: "sliding_log",
		SlidingLog: &policy.SlidingLogParams{
			Limit:  20,
			Window: policy.Duration(30 * time.Second),
		},
	}
	lim, err := buildLimiterFromPolicy(p, memOpts())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if lim == nil {
		t.Fatalf("expected non-nil limiter")
	}
}

func TestBuildLimiter_SlidingCounter_Memory(t *testing.T) {
	p := policy.Policy{
		Name:      "counter",
		Match:     "c:*",
		Algorithm: "sliding_counter",
		SlidingCounter: &policy.SlidingCounterParams{
			Limit:  200,
			Window: policy.Duration(5 * time.Minute),
		},
	}
	lim, err := buildLimiterFromPolicy(p, memOpts())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if lim == nil {
		t.Fatalf("expected non-nil limiter")
	}
}

func TestBuildLimiter_UnknownAlgorithm(t *testing.T) {
	p := policy.Policy{Name: "x", Match: "*", Algorithm: "leaky_bucket"}
	_, err := buildLimiterFromPolicy(p, memOpts())
	errorContains(t, err, "unknown algorithm")
}

func TestBuildLimiter_UnknownBackend(t *testing.T) {
	p := policy.Policy{
		Name:      "users",
		Match:     "user:*",
		Algorithm: "fixed_window",
		FixedWindow: &policy.FixedWindowParams{
			Limit:  10,
			Window: policy.Duration(time.Second),
		},
	}
	_, err := buildLimiterFromPolicy(p, BuildOptions{Backend: "etcd"})
	errorContains(t, err, "unknown backend")
}

func TestBuildLimiter_RedisRequiresClient(t *testing.T) {
	p := policy.Policy{
		Name:      "users",
		Match:     "user:*",
		Algorithm: "fixed_window",
		FixedWindow: &policy.FixedWindowParams{
			Limit:  10,
			Window: policy.Duration(time.Second),
		},
	}
	_, err := buildLimiterFromPolicy(p, BuildOptions{Backend: BackendRedis, RedisClient: nil})
	errorContains(t, err, "redis backend requires")
}

func TestBuildLimiter_MissingParamsPerAlgorithm(t *testing.T) {
	tests := []struct {
		name      string
		policy    policy.Policy
		errSubstr string
	}{
		{
			"fixed_window missing params",
			policy.Policy{Name: "x", Match: "*", Algorithm: "fixed_window"},
			"fixed_window params missing",
		},
		{
			"token_bucket missing params",
			policy.Policy{Name: "x", Match: "*", Algorithm: "token_bucket"},
			"token_bucket params missing",
		},
		{
			"sliding_log missing params",
			policy.Policy{Name: "x", Match: "*", Algorithm: "sliding_log"},
			"sliding_log params missing",
		},
		{
			"sliding_counter missing params",
			policy.Policy{Name: "x", Match: "*", Algorithm: "sliding_counter"},
			"sliding_counter params missing",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := buildLimiterFromPolicy(tt.policy, memOpts())
			errorContains(t, err, tt.errSubstr)
		})
	}
}

func TestBuildLimiter_DefaultsGCIntervalWhenZero(t *testing.T) {
	// Memory backend with GCInterval=0 should fall back to a 1s default —
	// otherwise stores that require gcInterval > 0 would reject construction.
	p := policy.Policy{
		Name:      "tb",
		Match:     "*",
		Algorithm: "token_bucket",
		TokenBucket: &policy.TokenBucketParams{
			Limit:      10,
			RefillRate: 1,
		},
	}
	lim, err := buildLimiterFromPolicy(p, BuildOptions{Backend: BackendMemory, GCInterval: 0})
	if err != nil {
		t.Fatalf("expected zero-GC to default, got: %v", err)
	}
	if lim == nil {
		t.Fatalf("expected non-nil limiter")
	}
}
