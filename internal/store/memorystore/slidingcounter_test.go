package memorystore

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dominik-matic/heimdallr/internal/clock"
)

// newTestSlidingCounterStore constructs a store with a controllable FakeClock.
// (No GC goroutine and no Close — the algorithm relies on rotation rather than
// a sweeper, so there's nothing to wind down.)
func newTestSlidingCounterStore(t *testing.T, limit int64, window time.Duration, start time.Time) (*SlidingCounterStore, *clock.FakeClock) {
	t.Helper()
	fc := clock.NewFakeClock(start)
	store, err := newSlidingCounterStoreWithClock(limit, window, fc)
	if err != nil {
		t.Fatalf("creating store: %v", err)
	}
	return store, fc
}

func TestNewSlidingCounterStore_Validation(t *testing.T) {
	tests := []struct {
		name    string
		limit   int64
		window  time.Duration
		wantErr bool
	}{
		{"valid minimal", 1, time.Second, false},
		{"valid typical", 100, time.Minute, false},
		{"zero limit", 0, time.Second, true},
		{"negative limit", -1, time.Second, true},
		{"zero window", 10, 0, true},
		{"sub-second window", 10, 500 * time.Millisecond, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, err := NewSlidingCounterStore(tt.limit, tt.window)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if store != nil {
					t.Fatalf("expected nil store on error, got %v", store)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if store == nil {
				t.Fatalf("expected non-nil store on success")
			}
		})
	}
}

func TestSlidingCounterStore_FirstCallAllowed(t *testing.T) {
	const limit = 5
	store, _ := newTestSlidingCounterStore(t, limit, 10*time.Second, time.Unix(0, 0))

	allowed, remaining, retryAfterMs := consume(t, store, "user:alice")

	if !allowed {
		t.Errorf("first call should be allowed")
	}
	if remaining != limit-1 {
		t.Errorf("remaining: want %d, got %d", limit-1, remaining)
	}
	if retryAfterMs != 0 {
		t.Errorf("retryAfterMs on allowed call: want 0, got %d", retryAfterMs)
	}
}

func TestSlidingCounterStore_AllowsUpToLimitInOneWindow(t *testing.T) {
	const limit = 5
	store, _ := newTestSlidingCounterStore(t, limit, 10*time.Second, time.Unix(0, 0))

	// In window 0 with no previous data, estimate equals current count.
	for i := int64(1); i <= limit; i++ {
		allowed, _, _ := consume(t, store, "user")
		if !allowed {
			t.Fatalf("call %d/%d should be allowed in fresh window", i, limit)
		}
	}

	// Next call: estimate == limit, denied.
	if allowed, _, _ := consume(t, store, "user"); allowed {
		t.Errorf("call %d should be denied", limit+1)
	}
}

func TestSlidingCounterStore_RetryAfter_WaitUntilNextWindow(t *testing.T) {
	// In the first window, previous is empty. When denied here, the algorithm
	// must use the "wait until next window" branch (since previous == 0).
	const limit = 3
	const window = 10 * time.Second
	store, fc := newTestSlidingCounterStore(t, limit, window, time.Unix(0, 0))

	// Exhaust the limit at T=0.
	for range limit {
		consume(t, store, "user")
	}

	// Advance to T=2s within the same window.
	fc.Advance(2 * time.Second)

	allowed, _, retryAfterMs := consume(t, store, "user")
	if allowed {
		t.Fatalf("expected denial")
	}
	// Wait branch: retryAfter = window - elapsed = 10s - 2s = 8s = 8000ms.
	if retryAfterMs != 8000 {
		t.Errorf("retryAfterMs: want 8000, got %d", retryAfterMs)
	}
}

func TestSlidingCounterStore_NormalRollover(t *testing.T) {
	// Window 0 fills up partially. When window 1 starts, the previous window's
	// count should still influence the estimate (weighted by fraction).
	const limit = 10
	const window = 10 * time.Second
	store, fc := newTestSlidingCounterStore(t, limit, window, time.Unix(0, 0))

	// Fire 5 calls in window 0.
	for range 5 {
		consume(t, store, "user")
	}

	// Advance to T=10s. First call here triggers rotation: previous = 5, current = 0.
	// elapsed in new window = 0, fraction = 1. estimate = 0 + 5*1 = 5.
	// 5 < 10, allow. current becomes 1.
	// remaining = limit - estimatedCount - 1 = 10 - 5 - 1 = 4.
	fc.Advance(window)

	allowed, remaining, _ := consume(t, store, "user")
	if !allowed {
		t.Errorf("first call in new window should be allowed")
	}
	if remaining != 4 {
		t.Errorf("remaining after rotation: want 4, got %d (previous=5 should still count)", remaining)
	}
}

func TestSlidingCounterStore_MultiWindowGap(t *testing.T) {
	// Skipping more than one window forward should clear BOTH current and
	// previous — nothing from the gap-window-or-earlier should leak into the
	// new window's estimate.
	const limit = 5
	const window = 10 * time.Second
	store, fc := newTestSlidingCounterStore(t, limit, window, time.Unix(0, 0))

	// Fill window 0.
	for range limit {
		consume(t, store, "user")
	}

	// Skip three windows forward.
	fc.Advance(3 * window)

	// State should be fully reset — first call gives a full remaining count.
	allowed, remaining, _ := consume(t, store, "user")
	if !allowed {
		t.Errorf("first call after multi-window gap should be allowed")
	}
	if remaining != limit-1 {
		t.Errorf("remaining after gap: want %d, got %d (both windows should be cleared)", limit-1, remaining)
	}
}

func TestSlidingCounterStore_RetryAfter_DecayBranch(t *testing.T) {
	// Reaches the "decay" branch of retryAfter: previous > 0 AND current < limit
	// AND estimate >= limit. The retryAfter math uses targetFraction.
	//
	// Setup:
	//   limit=10, window=10s
	//   - Fire 8 calls in window 0  → current=8
	//   - Advance to T=12s         → rotation: previous=8, current=0
	//                              → 2s into window 1, fraction=0.8
	//   - Fire 4 calls in window 1 → current=4 (each estimate < 10)
	//   - Fire 5th call            → estimate = 4 + 8*0.8 = 10.4, denied
	//
	// Decay math at denial:
	//   targetFraction = (10 - 4) / 8 = 0.75
	//   fractionDrop   = 0.8 - 0.75 = 0.05
	//   retryAfterMs   = ceil(0.05 * 10 * 1000) = 500
	const limit = 10
	const window = 10 * time.Second
	store, fc := newTestSlidingCounterStore(t, limit, window, time.Unix(0, 0))

	for range 8 {
		consume(t, store, "user")
	}

	fc.Advance(window + 2*time.Second) // T = 12s, 2s into window 1

	// Build current up to 4 in window 1.
	for i := range 4 {
		allowed, _, _ := consume(t, store, "user")
		if !allowed {
			t.Fatalf("setup: call %d in window 1 should be allowed", i+1)
		}
	}

	allowed, _, retryAfterMs := consume(t, store, "user")
	if allowed {
		t.Fatalf("expected denial: estimate should be 10.4")
	}
	// Expected ~500 in ideal arithmetic. Float64 rounding through math.Ceil
	// may produce 501 (e.g. 0.8 in binary is 0.7999... or 0.8000...004 — the
	// algorithm conservatively rounds up via Ceil, which is correct behavior
	// for retry-after hints).
	if retryAfterMs < 500 || retryAfterMs > 501 {
		t.Errorf("retryAfterMs (decay branch): want 500 or 501 (float epsilon), got %d", retryAfterMs)
	}
}

func TestSlidingCounterStore_PreviousWindowInfluencesEstimate(t *testing.T) {
	// At the very start of a new window, previous count fully contributes
	// (fraction = 1). Halfway through, it contributes half. At end, zero.
	//
	// This test verifies the linear decay by checking how many calls are
	// allowed at different points in the new window after fully filling
	// the previous one.
	const limit = 10
	const window = 10 * time.Second
	store, fc := newTestSlidingCounterStore(t, limit, window, time.Unix(0, 0))

	// Saturate window 0.
	for range limit {
		consume(t, store, "user")
	}

	// Advance to the middle of window 1: previous=10 contributes 10*0.5 = 5.
	// So current can grow to 5 before estimate hits limit.
	fc.Advance(window + window/2)

	allowedCount := int64(0)
	for {
		allowed, _, _ := consume(t, store, "user")
		if !allowed {
			break
		}
		allowedCount++
		if allowedCount > limit {
			t.Fatalf("infinite loop guard: allowed more than limit")
		}
	}

	// At mid-window with previous=10 contributing 5, current can reach 5 before
	// the next call's estimate (5 + 5 = 10) hits limit.
	if allowedCount != 5 {
		t.Errorf("expected 5 calls allowed at mid-window with previous=%d, got %d", limit, allowedCount)
	}
}

func TestSlidingCounterStore_MultipleKeysIndependent(t *testing.T) {
	const limit = 2
	store, _ := newTestSlidingCounterStore(t, limit, 10*time.Second, time.Unix(0, 0))

	consume(t, store, "a")
	consume(t, store, "a")
	if allowed, _, _ := consume(t, store, "a"); allowed {
		t.Fatalf("setup: expected key 'a' to be denied after limit")
	}

	allowed, remaining, _ := consume(t, store, "b")
	if !allowed {
		t.Errorf("key 'b' should be allowed (independent counter)")
	}
	if remaining != limit-1 {
		t.Errorf("key 'b' remaining: want %d, got %d", limit-1, remaining)
	}
}

func TestSlidingCounterStore_ConcurrentConsume(t *testing.T) {
	const limit = 100
	const goroutines = 500
	store, _ := newTestSlidingCounterStore(t, limit, 10*time.Second, time.Unix(0, 0))

	var (
		wg            sync.WaitGroup
		allowedCount  atomic.Int64
		deniedCount   atomic.Int64
		consumeErrors atomic.Int64
	)

	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			allowed, _, _, err := store.Consume(context.Background(), "shared")
			if err != nil {
				consumeErrors.Add(1)
				return
			}
			if allowed {
				allowedCount.Add(1)
			} else {
				deniedCount.Add(1)
			}
		}()
	}
	wg.Wait()

	if consumeErrors.Load() != 0 {
		t.Errorf("got %d consume errors", consumeErrors.Load())
	}
	// In a fresh window with no previous data, exactly `limit` calls should be allowed.
	if got := allowedCount.Load(); got != limit {
		t.Errorf("allowed: want exactly %d, got %d", limit, got)
	}
	if got := deniedCount.Load(); got != goroutines-limit {
		t.Errorf("denied: want %d, got %d", goroutines-limit, got)
	}
}
