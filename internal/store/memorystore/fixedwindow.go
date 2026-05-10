package memorystore

import (
	"context"
	"sync"
	"time"

	"github.com/dominik-matic/heimdallr/internal/ratelimit"
)

type entry struct {
	count  int64
	expiry time.Time
}

type FixedWindowStore struct {
	mu       sync.Mutex
	data     map[string]entry
	stop     chan struct{}
	stopOnce sync.Once
}

func NewFixedWindowStore() *FixedWindowStore {
	store := &FixedWindowStore{
		data: make(map[string]entry),
		stop: make(chan struct{}),
	}
	go store.gc(time.Minute)
	return store
}

func (f *FixedWindowStore) Close() {
	f.stopOnce.Do(func() {
		close(f.stop)
	})
}

func (f *FixedWindowStore) Increment(ctx context.Context, key string, ttl time.Duration) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.data[key]
	if !ok || time.Now().After(e.expiry) {
		f.data[key] = entry{count: 1, expiry: time.Now().Add(ttl)}
		return 1, nil
	}
	e.count++
	f.data[key] = e
	return e.count, nil
}

func (f *FixedWindowStore) gc(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			f.sweep()
		case <-f.stop:
			return
		}
	}
}

// TODO: sharded locking when key counts grow
func (f *FixedWindowStore) sweep() {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now()
	for key, e := range f.data {
		if now.After(e.expiry) {
			delete(f.data, key)
		}
	}
}

var _ ratelimit.FixedWindowStore = (*FixedWindowStore)(nil)
