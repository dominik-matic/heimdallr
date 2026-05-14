package memorystore

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dominik-matic/heimdallr/internal/clock"
	"github.com/dominik-matic/heimdallr/internal/ratelimit"
)

type FixedWindowStore struct {
	mu            sync.Mutex
	limit         int64
	windowSeconds int64
	currentIdx    int64
	counts        map[string]int64
	clock         clock.Clock
}

func NewFixedWindowStore(limit int64, window time.Duration) (*FixedWindowStore, error) {
	return newFixedWindowStoreWithClock(limit, window, clock.New())
}

func newFixedWindowStoreWithClock(limit int64, window time.Duration, clk clock.Clock) (*FixedWindowStore, error) {
	if limit < 1 {
		return nil, fmt.Errorf("limit must be at least 1")
	}
	if window < time.Second {
		return nil, fmt.Errorf("window must be at least one second long")
	}
	return &FixedWindowStore{
		limit:         limit,
		windowSeconds: int64(window.Seconds()),
		currentIdx:    -1,
		counts:        make(map[string]int64),
		clock:         clk,
	}, nil
}

func (f *FixedWindowStore) Increment(ctx context.Context, key string) (bool, int64, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	now := f.clock.Now()
	windowIdx := now.Unix() / f.windowSeconds

	if windowIdx != f.currentIdx {
		clear(f.counts)
		f.currentIdx = windowIdx
	}
	f.counts[key]++

	count := f.counts[key]
	allowed := count <= f.limit
	remaining := max(0, f.limit-count)
	retryAfterMs := int64(0)
	if !allowed {
		retryAfterMs = (f.windowSeconds*1000 - (now.UnixMilli() % (f.windowSeconds * 1000)))
	}

	return allowed, remaining, retryAfterMs, nil
}

var _ ratelimit.FixedWindowStore = (*FixedWindowStore)(nil)
