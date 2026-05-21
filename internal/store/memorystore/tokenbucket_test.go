package memorystore

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dominik-matic/heimdallr/internal/clock"
)

// newTestTokenBucketStore constructs a store with a controllable FakeClock and
// a deliberately long gcInterval so the GC goroutine doesn't fire during tests.
// Tests that exercise GC behavior call sweep() directly instead.
func newTestTokenBucketStore(t *testing.T, maxTokens int64, refillRate float64, start time.Time) (*TokenBucketStore, *clock.FakeClock) {
	t.Helper()
	fc := clock.NewFakeClock(start)
	store, err := newTokenBucketStoreWithClock(maxTokens, refillRate, time.Hour, fc)
	if err != nil {
		t.Fatalf("creating store: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	return store, fc
}

func TestNewTokenBucketStore_Validation(t *testing.T) {
	tests := []struct {
		name       string
		maxTokens  int64
		refillRate float64
		gcInterval time.Duration
		wantErr    bool
	}{
		{"valid minimal", 1, 0.1, time.Second, false},
		{"valid typical", 100, 10, time.Minute, false},
		{"zero maxTokens", 0, 1, time.Second, true},
		{"negative maxTokens", -1, 1, time.Second, true},
		{"zero refillRate", 10, 0, time.Second, true},
		{"negative refillRate", 10, -1, time.Second, true},
		{"zero gcInterval", 10, 1, 0, true},
		{"negative gcInterval", 10, 1, -time.Second, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, err := NewTokenBucketStore(tt.maxTokens, tt.refillRate, tt.gcInterval)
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

func TestTokenBucketStore_FirstCallAllowed(t *testing.T) {
	const maxTokens = 5
	store, _ := newTestTokenBucketStore(t, maxTokens, 1, time.Unix(0, 0))

	allowed, remaining, retryAfterMs := consume(t, store, "user:alice")

	if !allowed {
		t.Errorf("first call should be allowed (bucket starts full)")
	}
	if remaining != maxTokens-1 {
		t.Errorf("remaining: want %d, got %d", maxTokens-1, remaining)
	}
	if retryAfterMs != 0 {
		t.Errorf("retryAfterMs on allowed call: want 0, got %d", retryAfterMs)
	}
}

func TestTokenBucketStore_AllowsBurstUpToMaxTokens(t *testing.T) {
	// With a slow refill rate, all maxTokens calls in a tight burst should
	// succeed (no real refill in between).
	const maxTokens = 10
	store, _ := newTestTokenBucketStore(t, maxTokens, 0.1, time.Unix(0, 0))

	for i := int64(1); i <= maxTokens; i++ {
		allowed, remaining, _ := consume(t, store, "user")
		if !allowed {
			t.Fatalf("call %d/%d should be allowed (bucket burst)", i, maxTokens)
		}
		want := maxTokens - i
		if remaining != want {
			t.Errorf("call %d: remaining want %d, got %d", i, want, remaining)
		}
	}
}

func TestTokenBucketStore_DeniesWhenEmpty(t *testing.T) {
	const maxTokens = 3
	store, _ := newTestTokenBucketStore(t, maxTokens, 2, time.Unix(0, 0))

	// Drain the bucket without advancing time.
	for range maxTokens {
		consume(t, store, "user")
	}

	allowed, remaining, retryAfterMs := consume(t, store, "user")
	if allowed {
		t.Errorf("over-bucket call should be denied")
	}
	if remaining != 0 {
		t.Errorf("remaining: want 0, got %d", remaining)
	}
	// With 0 tokens and refillRate=2/sec, next token arrives in 1/2 = 500ms.
	if retryAfterMs != 500 {
		t.Errorf("retryAfterMs: want 500, got %d", retryAfterMs)
	}
}

func TestTokenBucketStore_RefillsOverTime(t *testing.T) {
	// Drain, then advance long enough for exactly one token to come back.
	const maxTokens = 5
	const refillRate = 2.0 // tokens per second
	store, fc := newTestTokenBucketStore(t, maxTokens, refillRate, time.Unix(0, 0))

	// Drain entirely.
	for range maxTokens {
		consume(t, store, "user")
	}
	if allowed, _, _ := consume(t, store, "user"); allowed {
		t.Fatalf("setup: expected denial after draining")
	}

	// 500ms at 2 tokens/sec → exactly 1 token refilled.
	fc.Advance(500 * time.Millisecond)

	allowed, _, _ := consume(t, store, "user")
	if !allowed {
		t.Errorf("after 500ms refill at 2/sec, one token should be available")
	}

	// And immediately after consuming the refilled token, we're back to denied.
	if allowed, _, _ := consume(t, store, "user"); allowed {
		t.Errorf("second call after partial refill should be denied")
	}
}

func TestTokenBucketStore_RefillCapsAtMaxTokens(t *testing.T) {
	const maxTokens = 5
	const refillRate = 10.0
	store, fc := newTestTokenBucketStore(t, maxTokens, refillRate, time.Unix(0, 0))

	// Consume one token to "register" the bucket, then wait far longer than
	// needed to fully refill.
	consume(t, store, "user")
	fc.Advance(1 * time.Hour)

	// Bucket should be at maxTokens. We can consume exactly maxTokens calls.
	for i := int64(1); i <= maxTokens; i++ {
		allowed, _, _ := consume(t, store, "user")
		if !allowed {
			t.Fatalf("call %d should be allowed after long-idle refill (bucket should be full)", i)
		}
	}

	// And the (maxTokens+1)th should be denied — the bucket capped, not unbounded.
	if allowed, _, _ := consume(t, store, "user"); allowed {
		t.Errorf("call beyond maxTokens should be denied (refill must cap at max)")
	}
}

func TestTokenBucketStore_RetryAfterMath(t *testing.T) {
	// At a partial-token state, retryAfter should be ceil((1-tokens)/rate * 1000).
	const maxTokens = 5
	const refillRate = 2.0
	store, fc := newTestTokenBucketStore(t, maxTokens, refillRate, time.Unix(0, 0))

	// Drain to zero.
	for range maxTokens {
		consume(t, store, "user")
	}
	if allowed, _, _ := consume(t, store, "user"); allowed {
		t.Fatalf("setup: expected denial after draining")
	}

	// Advance 300ms → 0.3 * 2 = 0.6 tokens accumulated. Still < 1, so deny.
	// retryAfter = ceil((1 - 0.6) / 2 * 1000) = ceil(200) = 200ms.
	fc.Advance(300 * time.Millisecond)

	allowed, _, retryAfterMs := consume(t, store, "user")
	if allowed {
		t.Fatalf("expected denial with 0.6 partial tokens")
	}
	if retryAfterMs != 200 {
		t.Errorf("retryAfterMs: want 200, got %d", retryAfterMs)
	}
}

func TestTokenBucketStore_MultipleKeysIndependent(t *testing.T) {
	const maxTokens = 2
	store, _ := newTestTokenBucketStore(t, maxTokens, 1, time.Unix(0, 0))

	consume(t, store, "a")
	consume(t, store, "a")
	if allowed, _, _ := consume(t, store, "a"); allowed {
		t.Fatalf("setup: expected key 'a' to be denied after draining")
	}

	allowed, remaining, _ := consume(t, store, "b")
	if !allowed {
		t.Errorf("key 'b' should be allowed (independent bucket)")
	}
	if remaining != maxTokens-1 {
		t.Errorf("key 'b' remaining: want %d, got %d", maxTokens-1, remaining)
	}
}

func TestTokenBucketStore_SweepRemovesFullIdleBuckets(t *testing.T) {
	// The GC goroutine isn't running during tests (long interval); we call
	// sweep() directly to exercise the cleanup logic deterministically.
	const maxTokens = 5
	const refillRate = 10.0
	store, fc := newTestTokenBucketStore(t, maxTokens, refillRate, time.Unix(0, 0))

	consume(t, store, "alice")

	// Verify bucket exists in state.
	store.mu.Lock()
	if _, ok := store.state["alice"]; !ok {
		store.mu.Unlock()
		t.Fatalf("setup: expected bucket for 'alice' in state")
	}
	store.mu.Unlock()

	// Advance long enough for the bucket to refill to full.
	// At refillRate=10/sec, 1 token takes 100ms. We consumed 1, so 100ms minimum.
	// Advance 1s to be safe.
	fc.Advance(1 * time.Second)

	store.sweep()

	// Bucket should be gone — a full idle bucket is indistinguishable from
	// a fresh one and gets reclaimed.
	store.mu.Lock()
	_, exists := store.state["alice"]
	store.mu.Unlock()
	if exists {
		t.Errorf("expected sweep to remove fully-refilled idle bucket")
	}
}

func TestTokenBucketStore_SweepKeepsActiveBuckets(t *testing.T) {
	// A bucket that isn't fully refilled yet should be preserved by sweep.
	const maxTokens = 5
	const refillRate = 1.0 // 1 token per second
	store, fc := newTestTokenBucketStore(t, maxTokens, refillRate, time.Unix(0, 0))

	// Drain the bucket.
	for range maxTokens {
		consume(t, store, "alice")
	}

	// Advance only 1s — at rate 1/sec, that's 1 token, still below maxTokens=5.
	fc.Advance(1 * time.Second)

	store.sweep()

	store.mu.Lock()
	_, exists := store.state["alice"]
	store.mu.Unlock()
	if !exists {
		t.Errorf("expected sweep to keep bucket that hasn't fully refilled")
	}
}

func TestTokenBucketStore_CloseIsIdempotent(t *testing.T) {
	// Multiple Close() calls should not panic (sync.Once protects close(stop)).
	store, err := newTokenBucketStoreWithClock(10, 1, time.Hour, clock.NewFakeClock(time.Unix(0, 0)))
	if err != nil {
		t.Fatalf("creating store: %v", err)
	}

	store.Close()
	store.Close()
	store.Close()
}

func TestTokenBucketStore_ConcurrentConsume(t *testing.T) {
	// With a very slow refill, the number of allowed calls in a tight burst
	// is bounded by maxTokens.
	const maxTokens = 100
	const goroutines = 500
	store, _ := newTestTokenBucketStore(t, maxTokens, 0.001, time.Unix(0, 0))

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
	if got := allowedCount.Load(); got != maxTokens {
		t.Errorf("allowed: want exactly %d, got %d", maxTokens, got)
	}
	if got := deniedCount.Load(); got != goroutines-maxTokens {
		t.Errorf("denied: want %d, got %d", goroutines-maxTokens, got)
	}
}
