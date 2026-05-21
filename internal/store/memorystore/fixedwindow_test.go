package memorystore

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dominik-matic/heimdallr/internal/clock"
	"github.com/dominik-matic/heimdallr/internal/ratelimit"
)

// newTestFixedWindowStore constructs a store with a controllable FakeClock so
// time-dependent behavior can be exercised deterministically (no time.Sleep).
func newTestFixedWindowStore(t *testing.T, limit int64, window time.Duration, start time.Time) (*FixedWindowStore, *clock.FakeClock) {
	t.Helper()
	fc := clock.NewFakeClock(start)
	store, err := newFixedWindowStoreWithClock(limit, window, fc)
	if err != nil {
		t.Fatalf("creating store: %v", err)
	}
	return store, fc
}

// consume calls Consume and fails the test on any error.
// Takes the ratelimit.Store interface so it can be shared across all
// algorithm test files in this package.
// Memory backend never returns an error, but this makes failures loud if that changes.
func consume(t *testing.T, s ratelimit.Store, key string) (allowed bool, remaining int64, retryAfterMs int64) {
	t.Helper()
	allowed, remaining, retryAfterMs, err := s.Consume(context.Background(), key)
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}
	return allowed, remaining, retryAfterMs
}

func TestNewFixedWindowStore_Validation(t *testing.T) {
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
			store, err := NewFixedWindowStore(tt.limit, tt.window)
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

func TestFixedWindowStore_FirstCallAllowed(t *testing.T) {
	store, _ := newTestFixedWindowStore(t, 5, 10*time.Second, time.Unix(0, 0))

	allowed, remaining, retryAfterMs := consume(t, store, "user:alice")

	if !allowed {
		t.Errorf("first call should be allowed")
	}
	if remaining != 4 {
		t.Errorf("remaining: want 4, got %d", remaining)
	}
	if retryAfterMs != 0 {
		t.Errorf("retryAfterMs on allowed call: want 0, got %d", retryAfterMs)
	}
}

func TestFixedWindowStore_AllowsUpToLimit(t *testing.T) {
	const limit = 5
	store, _ := newTestFixedWindowStore(t, limit, 10*time.Second, time.Unix(0, 0))

	for i := int64(1); i <= limit; i++ {
		allowed, remaining, _ := consume(t, store, "user:alice")
		if !allowed {
			t.Fatalf("call %d/%d should be allowed", i, limit)
		}
		want := limit - i
		if remaining != want {
			t.Errorf("call %d: remaining want %d, got %d", i, want, remaining)
		}
	}
}

func TestFixedWindowStore_DeniesOverLimit(t *testing.T) {
	const limit = 3
	store, _ := newTestFixedWindowStore(t, limit, 10*time.Second, time.Unix(0, 0))

	// Exhaust the limit.
	for range limit {
		consume(t, store, "user:alice")
	}

	// The next call must be denied.
	allowed, remaining, retryAfterMs := consume(t, store, "user:alice")
	if allowed {
		t.Errorf("over-limit call should be denied")
	}
	if remaining != 0 {
		t.Errorf("remaining on denial: want 0, got %d", remaining)
	}
	// At window start (t=0), retry-after should be a full window.
	if retryAfterMs != 10*1000 {
		t.Errorf("retryAfterMs at window start: want %d, got %d", 10*1000, retryAfterMs)
	}
}

func TestFixedWindowStore_RetryAfterMidWindow(t *testing.T) {
	const limit = 1
	const window = 10 * time.Second
	store, fc := newTestFixedWindowStore(t, limit, window, time.Unix(0, 0))

	// Use up the single allowance.
	consume(t, store, "user")

	// Move 3s into the window.
	fc.Advance(3 * time.Second)

	allowed, _, retryAfterMs := consume(t, store, "user")
	if allowed {
		t.Fatalf("expected denial mid-window")
	}
	// 10s window - 3s elapsed = 7s remaining = 7000ms.
	if retryAfterMs != 7000 {
		t.Errorf("retryAfterMs: want 7000, got %d", retryAfterMs)
	}
}

func TestFixedWindowStore_WindowRollover(t *testing.T) {
	const limit = 3
	const window = 10 * time.Second
	store, fc := newTestFixedWindowStore(t, limit, window, time.Unix(0, 0))

	// Exhaust the limit in window 0.
	for range limit {
		consume(t, store, "user:alice")
	}
	if allowed, _, _ := consume(t, store, "user:alice"); allowed {
		t.Fatalf("setup: expected denial after limit was reached")
	}

	// Advance to the next window.
	fc.Advance(window)

	// Counter should have reset.
	allowed, remaining, retryAfterMs := consume(t, store, "user:alice")
	if !allowed {
		t.Errorf("first call in new window should be allowed")
	}
	if remaining != limit-1 {
		t.Errorf("remaining in new window: want %d, got %d", limit-1, remaining)
	}
	if retryAfterMs != 0 {
		t.Errorf("retryAfterMs on allowed call: want 0, got %d", retryAfterMs)
	}
}

func TestFixedWindowStore_MultiWindowGap(t *testing.T) {
	// Skipping forward multiple windows should still reset cleanly.
	const limit = 3
	const window = 10 * time.Second
	store, fc := newTestFixedWindowStore(t, limit, window, time.Unix(0, 0))

	for range limit {
		consume(t, store, "user")
	}

	// Skip three windows.
	fc.Advance(3 * window)

	allowed, remaining, _ := consume(t, store, "user")
	if !allowed {
		t.Errorf("after multi-window gap, first call should be allowed")
	}
	if remaining != limit-1 {
		t.Errorf("remaining: want %d, got %d", limit-1, remaining)
	}
}

func TestFixedWindowStore_MultipleKeysIndependent(t *testing.T) {
	const limit = 2
	store, _ := newTestFixedWindowStore(t, limit, 10*time.Second, time.Unix(0, 0))

	// Exhaust key "a".
	consume(t, store, "a")
	consume(t, store, "a")
	if allowed, _, _ := consume(t, store, "a"); allowed {
		t.Fatalf("setup: expected key 'a' to be denied after limit")
	}

	// Key "b" should be unaffected.
	allowed, remaining, _ := consume(t, store, "b")
	if !allowed {
		t.Errorf("key 'b' should be allowed (independent counter)")
	}
	if remaining != limit-1 {
		t.Errorf("key 'b' remaining: want %d, got %d", limit-1, remaining)
	}
}

func TestFixedWindowStore_ConcurrentConsume(t *testing.T) {
	const limit = 100
	const goroutines = 500
	store, _ := newTestFixedWindowStore(t, limit, 10*time.Second, time.Unix(0, 0))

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
	if got := allowedCount.Load(); got != limit {
		t.Errorf("allowed: want exactly %d, got %d", limit, got)
	}
	if got := deniedCount.Load(); got != goroutines-limit {
		t.Errorf("denied: want %d, got %d", goroutines-limit, got)
	}
}
