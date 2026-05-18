package main

import (
	"fmt"
	"time"

	"github.com/dominik-matic/heimdallr/internal/dispatcher"
	"github.com/dominik-matic/heimdallr/internal/policy"
	"github.com/dominik-matic/heimdallr/internal/ratelimit"
	"github.com/dominik-matic/heimdallr/internal/store/memorystore"
	"github.com/dominik-matic/heimdallr/internal/store/redisstore"
	"github.com/redis/go-redis/v9"
)

type Backend string

const (
	BackendMemory Backend = "memory"
	BackendRedis  Backend = "redis"
)

type BuildOptions struct {
	Backend     Backend
	RedisClient *redis.Client
	GCInterval  time.Duration
}

func buildLimiterFromPolicy(p policy.Policy, opts BuildOptions) (*ratelimit.Limiter, error) {
	if opts.Backend == BackendRedis && opts.RedisClient == nil {
		return nil, fmt.Errorf("redis backend requires a non-nil client")
	}
	if opts.Backend == BackendMemory && opts.GCInterval == 0 {
		opts.GCInterval = time.Second
	}
	if opts.Backend != BackendMemory && opts.Backend != BackendRedis {
		return nil, fmt.Errorf("unknown backend %q", opts.Backend)
	}

	var store ratelimit.Store
	var err error

	switch p.Algorithm {
	case "fixed_window":
		if p.FixedWindow == nil {
			return nil, fmt.Errorf("policy %q: fixed_window params missing", p.Name)
		}
		switch opts.Backend {
		case BackendMemory:
			store, err = memorystore.NewFixedWindowStore(p.FixedWindow.Limit, time.Duration(p.FixedWindow.Window))
		case BackendRedis:
			store, err = redisstore.NewFixedWindowStore(opts.RedisClient, p.FixedWindow.Limit, time.Duration(p.FixedWindow.Window))
		}
		if err != nil {
			return nil, err
		}
		return ratelimit.NewLimiter(p.Name, store, p.FixedWindow.Limit)
	case "token_bucket":
		if p.TokenBucket == nil {
			return nil, fmt.Errorf("policy %q: token_bucket params missing", p.Name)
		}
		switch opts.Backend {
		case BackendMemory:
			store, err = memorystore.NewTokenBucketStore(p.TokenBucket.Limit, p.TokenBucket.RefillRate, opts.GCInterval)
		case BackendRedis:
			store, err = redisstore.NewTokenBucketStore(opts.RedisClient, p.TokenBucket.Limit, p.TokenBucket.RefillRate)
		}
		if err != nil {
			return nil, err
		}
		return ratelimit.NewLimiter(p.Name, store, p.TokenBucket.Limit)
	case "sliding_log":
		if p.SlidingLog == nil {
			return nil, fmt.Errorf("policy %q: sliding_log params missing", p.Name)
		}
		switch opts.Backend {
		case BackendMemory:
			store, err = memorystore.NewSlidingLogStore(p.SlidingLog.Limit, time.Duration(p.SlidingLog.Window), opts.GCInterval)
		case BackendRedis:
			store, err = redisstore.NewSlidingLogStore(opts.RedisClient, p.SlidingLog.Limit, time.Duration(p.SlidingLog.Window))
		}
		if err != nil {
			return nil, err
		}
		return ratelimit.NewLimiter(p.Name, store, p.SlidingLog.Limit)
	case "sliding_counter":
		if p.SlidingCounter == nil {
			return nil, fmt.Errorf("policy %q: sliding_counter params missing", p.Name)
		}
		switch opts.Backend {
		case BackendMemory:
			store, err = memorystore.NewSlidingCounterStore(p.SlidingCounter.Limit, time.Duration(p.SlidingCounter.Window))
		case BackendRedis:
			store, err = redisstore.NewSlidingCounterStore(opts.RedisClient, p.SlidingCounter.Limit, time.Duration(p.SlidingCounter.Window))
		}
		if err != nil {
			return nil, err
		}
		return ratelimit.NewLimiter(p.Name, store, p.SlidingCounter.Limit)
	default:
		return nil, fmt.Errorf("unknown algorithm %q", p.Algorithm)
	}
}

func loadAndBuildEntries(policyPath string, opts BuildOptions) ([]dispatcher.Entry, error) {
	policies, err := policy.LoadFromFile(policyPath)
	if err != nil {
		return nil, fmt.Errorf("loading policies: %w", err)
	}

	var entries []dispatcher.Entry
	for _, p := range policies {
		limiter, err := buildLimiterFromPolicy(p, opts)
		if err != nil {
			return nil, fmt.Errorf("building limiter for policy %q: %w", p.Name, err)
		}
		entries = append(entries, dispatcher.Entry{Policy: p, Limiter: limiter})
	}
	return entries, nil
}
