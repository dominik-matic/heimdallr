package memorystore

import (
	"context"
	"sync"

	"github.com/dominik-matic/heimdallr/internal/ratelimit"
)

type FixedWindowStore struct {
	mu         sync.Mutex
	currentIdx int64
	counts     map[string]int64
}

func NewFixedWindowStore() *FixedWindowStore {
	return &FixedWindowStore{
		currentIdx: -1,
		counts:     make(map[string]int64),
	}
}

func (f *FixedWindowStore) Increment(ctx context.Context, key string, windowIdx int64) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if windowIdx != f.currentIdx {
		clear(f.counts)
		f.currentIdx = windowIdx
	}
	f.counts[key]++
	return f.counts[key], nil
}

var _ ratelimit.FixedWindowStore = (*FixedWindowStore)(nil)
