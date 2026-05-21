package memorystore

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dominik-matic/heimdallr/internal/clock"
)

// newTestSlidingLogStore constructs a store with a controllable FakeClock and
// a deliberately long gcInterval so the GC goroutine doesn't fire during tests.
func newTestSlidingLogStore(t *testing.T, logSize int64, window time.Duration, start time.Time) (*SlidingLogStore, *clock.FakeClock) {
	t.Helper()
	fc := clock.NewFakeClock(start)
	store, err := newSlidingLogStoreWithClock(logSize, window, time.Hour, fc)
	if err != nil {
		t.Fatalf("creating store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	return store, fc
}

func TestNewSlidingLogStore_Validation(t *testing.T) {
	tests := []struct {
		name    string
		logSize int64
		window  time.Duration
		wantErr bool
	}{
		{"valid minimal", 1, 2 * time.Millisecond, false},
		{"valid typical", 100, time.Minute, false},
		{"zero logSize", 0, time.Second, true},
		{"negative logSize", -1, time.Second, true},
		{"zero window", 10, 0, true},
		{"sub-millisecond window", 10, time.Millisecond, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, err := NewSlidingLogStore(tt.logSize, tt.window, time.Hour)
			if store != nil {
				t.Cleanup(func() { store.Close() })
			}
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

func TestSlidingLogStore_FirstCallAllowed(t *testing.T) {
	const logSize = 5
	store, _ := newTestSlidingLogStore(t, logSize, 10*time.Second, time.Unix(0, 0))

	allowed, remaining, retryAfterMs := consume(t, store, "user:alice")

	if !allowed {
		t.Errorf("first call should be allowed")
	}
	if remaining != logSize-1 {
		t.Errorf("remaining: want %d, got %d", logSize-1, remaining)
	}
	if retryAfterMs != 0 {
		t.Errorf("retryAfterMs on allowed call: want 0, got %d", retryAfterMs)
	}
}

func TestSlidingLogStore_AllowsUpToLogSize(t *testing.T) {
	const logSize = 5
	store, _ := newTestSlidingLogStore(t, logSize, 10*time.Second, time.Unix(0, 0))

	for i := int64(1); i <= logSize; i++ {
		allowed, remaining, _ := consume(t, store, "user")
		if !allowed {
			t.Fatalf("call %d/%d should be allowed", i, logSize)
		}
		want := logSize - i
		if remaining != want {
			t.Errorf("call %d: remaining want %d, got %d", i, want, remaining)
		}
	}
}

func TestSlidingLogStore_DeniesAtLogSize(t *testing.T) {
	const logSize = 3
	const window = 10 * time.Second
	store, _ := newTestSlidingLogStore(t, logSize, window, time.Unix(0, 0))

	for range logSize {
		consume(t, store, "user")
	}

	allowed, remaining, retryAfterMs := consume(t, store, "user")
	if allowed {
		t.Errorf("over-logSize call should be denied")
	}
	if remaining != 0 {
		t.Errorf("remaining: want 0, got %d", remaining)
	}
	// All entries were stamped at T=0, oldest will age out at T=window.
	// Now is also T=0, so retryAfter should equal the full window.
	if retryAfterMs != window.Milliseconds() {
		t.Errorf("retryAfterMs: want %d, got %d", window.Milliseconds(), retryAfterMs)
	}
}

func TestSlidingLogStore_TrimAgesOutEntries(t *testing.T) {
	// After the window fully passes, all entries should be trimmed and
	// the log starts fresh.
	const logSize = 3
	const window = 10 * time.Second
	store, fc := newTestSlidingLogStore(t, logSize, window, time.Unix(0, 0))

	// Exhaust the log.
	for range logSize {
		consume(t, store, "user")
	}
	if allowed, _, _ := consume(t, store, "user"); allowed {
		t.Fatalf("setup: expected denial after exhausting log")
	}

	// Advance past the full window. All entries timestamped at T=0 are now
	// older than (now - window), so trim removes them.
	fc.Advance(window + time.Second)

	allowed, remaining, retryAfterMs := consume(t, store, "user")
	if !allowed {
		t.Errorf("after window passes, first call should be allowed")
	}
	if remaining != logSize-1 {
		t.Errorf("remaining: want %d, got %d", logSize-1, remaining)
	}
	if retryAfterMs != 0 {
		t.Errorf("retryAfterMs on allowed call: want 0, got %d", retryAfterMs)
	}
}

func TestSlidingLogStore_SlotsReturnOneAtATime(t *testing.T) {
	// The signature property of sliding log: refill mirrors the spend pattern.
	// Stagger N requests, then advance just enough for the OLDEST to age out
	// and verify only ONE slot opens up (not all of them).
	const logSize = 3
	const window = 10 * time.Second
	store, fc := newTestSlidingLogStore(t, logSize, window, time.Unix(0, 0))

	// Fire 3 requests, each 1 second apart: T=0, T=1s, T=2s.
	consume(t, store, "user")
	fc.Advance(1 * time.Second)
	consume(t, store, "user")
	fc.Advance(1 * time.Second)
	consume(t, store, "user")
	// Now T=2s. Log: [0, 1, 2]. Next call denied.
	if allowed, _, _ := consume(t, store, "user"); allowed {
		t.Fatalf("setup: expected denial when log is full")
	}

	// Advance to T=window+0.5s (just past when the entry at T=0 ages out,
	// but well before the entry at T=1s would).
	fc.Advance(window - 2*time.Second + 500*time.Millisecond)

	// First entry (T=0) should be trimmed; entries at T=1s, T=2s remain.
	// So one slot is available.
	allowed, _, _ := consume(t, store, "user")
	if !allowed {
		t.Errorf("expected first call to be allowed (one slot opened)")
	}

	// Immediately after, log is full again. Next call denied.
	if allowed, _, _ := consume(t, store, "user"); allowed {
		t.Errorf("expected immediate next call to be denied (log full again)")
	}
}

func TestSlidingLogStore_RetryAfterReflectsOldestEntry(t *testing.T) {
	// retryAfter = oldest_entry_timestamp + window - now.
	const logSize = 2
	const window = 10 * time.Second
	store, fc := newTestSlidingLogStore(t, logSize, window, time.Unix(0, 0))

	// Two entries: T=0, T=3s.
	consume(t, store, "user")
	fc.Advance(3 * time.Second)
	consume(t, store, "user")
	// Now T=3s. Log full. Next call denied.

	allowed, _, retryAfterMs := consume(t, store, "user")
	if allowed {
		t.Fatalf("expected denial")
	}
	// Oldest entry at T=0, ages out at T=window=10s. We're at T=3s.
	// retryAfter = 0 + 10s - 3s = 7s = 7000ms.
	if retryAfterMs != 7000 {
		t.Errorf("retryAfterMs: want 7000, got %d", retryAfterMs)
	}
}

func TestSlidingLogStore_MultipleKeysIndependent(t *testing.T) {
	const logSize = 2
	store, _ := newTestSlidingLogStore(t, logSize, 10*time.Second, time.Unix(0, 0))

	consume(t, store, "a")
	consume(t, store, "a")
	if allowed, _, _ := consume(t, store, "a"); allowed {
		t.Fatalf("setup: expected key 'a' to be denied after exhausting log")
	}

	allowed, remaining, _ := consume(t, store, "b")
	if !allowed {
		t.Errorf("key 'b' should be allowed (independent log)")
	}
	if remaining != logSize-1 {
		t.Errorf("key 'b' remaining: want %d, got %d", logSize-1, remaining)
	}
}

func TestSlidingLogStore_SweepRemovesFullyExpired(t *testing.T) {
	// Keys whose entire log has aged out should be removed by sweep.
	const logSize = 3
	const window = 10 * time.Second
	store, fc := newTestSlidingLogStore(t, logSize, window, time.Unix(0, 0))

	consume(t, store, "alice")

	store.mu.Lock()
	if _, ok := store.state["alice"]; !ok {
		store.mu.Unlock()
		t.Fatalf("setup: expected log for 'alice' in state")
	}
	store.mu.Unlock()

	// Advance past the full window so even the newest entry has aged out.
	fc.Advance(window + time.Second)

	store.sweep()

	store.mu.Lock()
	_, exists := store.state["alice"]
	store.mu.Unlock()
	if exists {
		t.Errorf("expected sweep to remove fully-expired log")
	}
}

func TestSlidingLogStore_SweepKeepsActiveEntries(t *testing.T) {
	// A log with at least one entry still in the window should be kept.
	const logSize = 3
	const window = 10 * time.Second
	store, fc := newTestSlidingLogStore(t, logSize, window, time.Unix(0, 0))

	consume(t, store, "alice")

	// Advance only halfway through the window.
	fc.Advance(window / 2)

	store.sweep()

	store.mu.Lock()
	_, exists := store.state["alice"]
	store.mu.Unlock()
	if !exists {
		t.Errorf("expected sweep to keep log with entries still in window")
	}
}

func TestSlidingLogStore_CloseIsIdempotent(t *testing.T) {
	store, err := newSlidingLogStoreWithClock(10, time.Second, time.Hour, clock.NewFakeClock(time.Unix(0, 0)))
	if err != nil {
		t.Fatalf("creating store: %v", err)
	}

	store.Close()
	store.Close()
	store.Close()
}

func TestSlidingLogStore_ConcurrentConsume(t *testing.T) {
	const logSize = 100
	const goroutines = 500
	store, _ := newTestSlidingLogStore(t, logSize, 10*time.Second, time.Unix(0, 0))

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
	if got := allowedCount.Load(); got != logSize {
		t.Errorf("allowed: want exactly %d, got %d", logSize, got)
	}
	if got := deniedCount.Load(); got != goroutines-logSize {
		t.Errorf("denied: want %d, got %d", goroutines-logSize, got)
	}
}
