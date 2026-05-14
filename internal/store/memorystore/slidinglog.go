package memorystore

import (
	"container/list"
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dominik-matic/heimdallr/internal/clock"
	"github.com/dominik-matic/heimdallr/internal/ratelimit"
)

type SlidingLogStore struct {
	mu       sync.Mutex
	logSize  int64
	window   time.Duration
	state    map[string]*list.List
	stop     chan struct{}
	stopOnce sync.Once
	clock    clock.Clock
}

func NewSlidingLogStore(logSize int64, window time.Duration, gcInterval time.Duration) (*SlidingLogStore, error) {
	return newSlidingLogStoreWithClock(logSize, window, gcInterval, clock.New())
}

func newSlidingLogStoreWithClock(logSize int64, window time.Duration, gcInterval time.Duration, clk clock.Clock) (*SlidingLogStore, error) {
	if logSize < 1 {
		return nil, fmt.Errorf("logSize must be at least 1")
	}
	if window <= time.Millisecond {
		return nil, fmt.Errorf("window cannot be shorter than a millisecond")
	}
	slStore := &SlidingLogStore{
		logSize: logSize,
		window:  window,
		state:   make(map[string]*list.List),
		stop:    make(chan struct{}),
		clock:   clk,
	}

	go slStore.gc(gcInterval)

	return slStore, nil
}

func (s *SlidingLogStore) Close() {
	s.stopOnce.Do(func() {
		close(s.stop)
	})
}

func (s *SlidingLogStore) TrimAndAdd(ctx context.Context, key string) (bool, int64, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now()

	log, ok := s.state[key]
	if !ok {
		log = list.New()
		s.state[key] = log
	}

	cutoff := now.Add(-s.window)
	for log.Len() > 0 {
		front := log.Front()
		if front.Value.(time.Time).Before(cutoff) {
			log.Remove(front)
		} else {
			break
		}
	}
	allowed := false
	retryAfterMs := int64(0)
	if log.Len() < int(s.logSize) {
		log.PushBack(now)
		allowed = true
	} else {
		retryAfterMs = log.Front().Value.(time.Time).Add(s.window).Sub(now).Milliseconds()
	}

	remaining := max(0, s.logSize-int64(log.Len()))

	return allowed, remaining, retryAfterMs, nil

}

func (s *SlidingLogStore) gc(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.sweep()
		case <-s.stop:
			return
		}
	}
}

// replace with sharding approach later
func (s *SlidingLogStore) sweep() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now()
	cutoff := now.Add(-s.window)
	for key, log := range s.state {
		if log.Back().Value.(time.Time).Before(cutoff) {
			delete(s.state, key)
		}
	}
}

var _ ratelimit.SlidingLogStore = (*SlidingLogStore)(nil)
