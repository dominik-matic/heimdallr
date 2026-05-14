package memorystore

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/dominik-matic/heimdallr/internal/clock"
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
	stop       chan struct{}
	stopOnce   sync.Once
	clock      clock.Clock
}

func NewTokenBucketStore(maxTokens int64, refillRate float64, gcInterval time.Duration) (*TokenBucketStore, error) {
	return newTokenBucketStoreWithClock(maxTokens, refillRate, gcInterval, clock.New())
}

func newTokenBucketStoreWithClock(maxTokens int64, refillRate float64, gcInterval time.Duration, clk clock.Clock) (*TokenBucketStore, error) {
	if maxTokens < 1 {
		return nil, fmt.Errorf("maxTokens must be >= 1")
	}
	if refillRate <= 0 {
		return nil, fmt.Errorf("refillRate must be > 0")
	}
	if gcInterval <= 0 {
		return nil, fmt.Errorf("gcInterval must be > 0")
	}
	tbStore := &TokenBucketStore{
		maxTokens:  maxTokens,
		refillRate: refillRate,
		state:      make(map[string]bucketState),
		stop:       make(chan struct{}),
		clock:      clk,
	}

	go tbStore.gc(gcInterval)

	return tbStore, nil
}

func (t *TokenBucketStore) Close() {
	t.stopOnce.Do(func() {
		close(t.stop)
	})
}

func (t *TokenBucketStore) RefillAndConsume(ctx context.Context, key string) (bool, int64, int64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.clock.Now()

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

	remaining := int64(math.Floor(newTokens))
	return allowed, remaining, retryAfterMs, nil
}

func (t *TokenBucketStore) gc(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			t.sweep()
		case <-t.stop:
			return
		}
	}
}

// replace with sharding approach later
func (t *TokenBucketStore) sweep() {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.clock.Now()
	for key, bucket := range t.state {
		elapsed := now.Sub(bucket.lastRefill).Seconds()
		if bucket.tokens+elapsed*t.refillRate >= float64(t.maxTokens) {
			delete(t.state, key)
		}
	}
}

var _ ratelimit.TokenBucketStore = (*TokenBucketStore)(nil)
