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

type SlidingCounterStore struct {
	mu            sync.Mutex
	limit         int64
	windowSeconds int64
	currentIdx    int64
	current       map[string]int64
	previous      map[string]int64
	clock         clock.Clock
}

func NewSlidingCounterStore(limit int64, window time.Duration) (*SlidingCounterStore, error) {
	return newSlidingCounterStoreWithClock(limit, window, clock.New())
}

func newSlidingCounterStoreWithClock(limit int64, window time.Duration, clk clock.Clock) (*SlidingCounterStore, error) {
	if limit < 1 {
		return nil, fmt.Errorf("limit must be at least 1")
	}
	if window < time.Second {
		return nil, fmt.Errorf("window must be at least one second long")
	}
	return &SlidingCounterStore{
		limit:         limit,
		windowSeconds: int64(window.Seconds()),
		currentIdx:    -1,
		current:       make(map[string]int64),
		previous:      make(map[string]int64),
		clock:         clk,
	}, nil
}

func (s *SlidingCounterStore) RollAndIncrement(ctx context.Context, key string) (bool, int64, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now()

	windowIdx := now.Unix() / s.windowSeconds

	if windowIdx == s.currentIdx+1 {
		s.current, s.previous = s.previous, s.current
		clear(s.current)
	} else if windowIdx > s.currentIdx+1 {
		clear(s.current)
		clear(s.previous)
	}
	s.currentIdx = windowIdx

	windowStart := time.Unix(windowIdx*s.windowSeconds, 0)
	elapsed := now.Sub(windowStart)

	limitF := float64(s.limit)
	windowSecondsF := float64(s.windowSeconds)
	prevF := float64(s.previous[key])
	currF := float64(s.current[key])

	fraction := 1.0 - (elapsed.Seconds() / windowSecondsF)
	estimatedCount := currF + prevF*fraction

	allowed := false
	retryAfterMs := int64(0)
	if estimatedCount < limitF {
		allowed = true
		s.current[key]++
	} else {
		if prevF <= 0 || currF >= limitF {
			// wait until next window
			retryAfterMs = (s.windowSeconds * 1000) - elapsed.Milliseconds()
		} else {
			targetFraction := (limitF - currF) / prevF
			fractionDrop := fraction - targetFraction
			retryAfterMs = int64(math.Ceil(fractionDrop * windowSecondsF * 1000))
		}
	}

	remaining := s.limit - int64(estimatedCount)
	if allowed {
		remaining--
	}
	remaining = max(0, remaining)

	return allowed, remaining, retryAfterMs, nil
}

var _ ratelimit.SlidingCounterStore = (*SlidingCounterStore)(nil)
