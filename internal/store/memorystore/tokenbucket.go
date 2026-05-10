package memorystore

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/dominik-matic/heimdallr/internal/ratelimit"
)

type bucketState struct {
	tokens     float64
	lastRefill time.Time
}

type TokenBucketStore struct {
	mu         sync.Mutex
	maxTokens  int64
	refillRate float64 // tokens per second
	state      map[string]bucketState
}

func NewTokenBucketStore(maxTokens int64, refillRate float64) (*TokenBucketStore, error) {
	if maxTokens < 1 {
		return nil, fmt.Errorf("maxTokens must be >= 1")
	}
	if refillRate <= 0 {
		return nil, fmt.Errorf("refillRate must be > 0")
	}
	return &TokenBucketStore{
		maxTokens:  maxTokens,
		refillRate: refillRate,
		state:      make(map[string]bucketState),
	}, nil
}

func (t *TokenBucketStore) RefillAndConsume(ctx context.Context, key string, now time.Time) (bool, float64, int64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	bucket, ok := t.state[key]
	if !ok {
		bucket = bucketState{
			tokens:     float64(t.maxTokens),
			lastRefill: now,
		}
	}

	elapsed := now.Sub(bucket.lastRefill).Seconds()
	newTokens := min(float64(t.maxTokens), bucket.tokens+elapsed*t.refillRate)

	allowed := false
	retryAfterMs := int64(0)
	if newTokens >= 1 {
		newTokens -= 1.0
		allowed = true
	} else {
		retryAfterMs = int64(math.Ceil((1.0 - newTokens) / t.refillRate * 1000))
	}

	bucket.tokens = newTokens
	bucket.lastRefill = now
	t.state[key] = bucket

	remaining := math.Floor(newTokens)
	return allowed, remaining, retryAfterMs, nil
}

var _ ratelimit.TokenBucketStore = (*TokenBucketStore)(nil)
