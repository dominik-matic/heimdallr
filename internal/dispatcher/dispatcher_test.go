package dispatcher

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/dominik-matic/heimdallr/internal/metrics"
	"github.com/dominik-matic/heimdallr/internal/policy"
	"github.com/dominik-matic/heimdallr/internal/ratelimit"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// mockStore is a minimal ratelimit.Store: it always allows and records which
// key it last saw. We use it to construct real *ratelimit.Limiter values for
// the dispatcher tests so we can verify which limiter received the call.
type mockStore struct {
	id       string
	calls    atomic.Int64
	lastKey  atomic.Value // string
	allowed  bool
	failWith error
}

func (m *mockStore) Consume(ctx context.Context, key string) (bool, int64, int64, error) {
	m.calls.Add(1)
	m.lastKey.Store(key)
	if m.failWith != nil {
		return false, 0, 0, m.failWith
	}
	return m.allowed, 0, 0, nil
}

func (m *mockStore) LastKey() string {
	v := m.lastKey.Load()
	if v == nil {
		return ""
	}
	return v.(string)
}

// makeEntry builds a real ratelimit.Limiter wired to a fresh mockStore and
// pairs it with a policy that matches the given pattern.
func makeEntry(t *testing.T, name, match string) (Entry, *mockStore) {
	t.Helper()
	store := &mockStore{id: name, allowed: true}
	lim, err := ratelimit.NewLimiter(name, store, 10)
	if err != nil {
		t.Fatalf("NewLimiter(%q): %v", name, err)
	}
	return Entry{
		Policy:  policy.Policy{Name: name, Match: match},
		Limiter: lim,
	}, store
}

func TestNewDispatcher_Validation(t *testing.T) {
	good, _ := makeEntry(t, "p", "user:*")

	tests := []struct {
		name    string
		entries []Entry
		wantErr bool
	}{
		{"valid single", []Entry{good}, false},
		{"empty entries", []Entry{}, true},
		{"nil entries", nil, true},
		{"nil limiter", []Entry{{Policy: policy.Policy{Name: "x", Match: "*"}, Limiter: nil}}, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, err := NewDispatcher(tt.entries)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if d != nil {
					t.Fatalf("expected nil dispatcher on error, got %v", d)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if d == nil {
				t.Fatalf("expected non-nil dispatcher on success")
			}
		})
	}
}

func TestDispatcher_Check_RoutesToMatchingPolicy(t *testing.T) {
	userEntry, userStore := makeEntry(t, "users", "user:*")
	orgEntry, orgStore := makeEntry(t, "orgs", "org:*")

	d, err := NewDispatcher([]Entry{userEntry, orgEntry})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	if _, err := d.Check(context.Background(), "user:alice"); err != nil {
		t.Fatalf("Check user:alice: %v", err)
	}
	if userStore.calls.Load() != 1 {
		t.Errorf("user store calls: want 1, got %d", userStore.calls.Load())
	}
	if orgStore.calls.Load() != 0 {
		t.Errorf("org store should not have been called, got %d", orgStore.calls.Load())
	}

	if _, err := d.Check(context.Background(), "org:acme"); err != nil {
		t.Fatalf("Check org:acme: %v", err)
	}
	if orgStore.calls.Load() != 1 {
		t.Errorf("org store calls: want 1, got %d", orgStore.calls.Load())
	}
}

func TestDispatcher_Check_FirstMatchWins(t *testing.T) {
	// Both policies match "user:alice". The first one in the slice should
	// receive the call; the second should never be consulted.
	specific, specificStore := makeEntry(t, "specific", "user:*")
	catchall, catchallStore := makeEntry(t, "catchall", "*")

	d, err := NewDispatcher([]Entry{specific, catchall})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	if _, err := d.Check(context.Background(), "user:alice"); err != nil {
		t.Fatalf("Check: %v", err)
	}
	if specificStore.calls.Load() != 1 {
		t.Errorf("specific store calls: want 1, got %d", specificStore.calls.Load())
	}
	if catchallStore.calls.Load() != 0 {
		t.Errorf("catchall store must not be called when earlier policy matches, got %d", catchallStore.calls.Load())
	}
}

func TestDispatcher_Check_NoMatchReturnsError(t *testing.T) {
	entry, store := makeEntry(t, "users", "user:*")
	d, err := NewDispatcher([]Entry{entry})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	result, err := d.Check(context.Background(), "org:acme")
	if !errors.Is(err, ErrNoMatchingPolicy) {
		t.Errorf("expected ErrNoMatchingPolicy, got %v", err)
	}
	if result != (ratelimit.CheckResult{}) {
		t.Errorf("expected empty CheckResult on no-match, got %+v", result)
	}
	if store.calls.Load() != 0 {
		t.Errorf("limiter must not be consulted on no-match, got %d calls", store.calls.Load())
	}
}

func TestDispatcher_Check_NoMatchIncrementsCounter(t *testing.T) {
	entry, _ := makeEntry(t, "users", "user:*")
	d, err := NewDispatcher([]Entry{entry})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	before := testutil.ToFloat64(metrics.NoMatch)
	_, _ = d.Check(context.Background(), "no-prefix-here")
	_, _ = d.Check(context.Background(), "still-no-match")
	after := testutil.ToFloat64(metrics.NoMatch)

	if delta := after - before; delta != 2 {
		t.Errorf("NoMatch counter: want delta 2, got %v", delta)
	}
}

func TestDispatcher_Reload_ValidationFailurePreservesOldEntries(t *testing.T) {
	// A failed Reload must not clobber the previously-stored entries.
	oldEntry, oldStore := makeEntry(t, "old", "user:*")
	d, err := NewDispatcher([]Entry{oldEntry})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	// Bad reload: entry with nil limiter.
	bad := []Entry{{Policy: policy.Policy{Name: "broken", Match: "*"}, Limiter: nil}}
	if _, err := d.Reload(bad); err == nil {
		t.Fatalf("Reload with nil limiter should fail")
	}

	// Old entry must still be active.
	if _, err := d.Check(context.Background(), "user:alice"); err != nil {
		t.Errorf("Check after failed reload: %v", err)
	}
	if oldStore.calls.Load() != 1 {
		t.Errorf("old limiter should still be active, got %d calls", oldStore.calls.Load())
	}
}

func TestDispatcher_Reload_EmptyEntriesRejected(t *testing.T) {
	entry, _ := makeEntry(t, "p", "*")
	d, err := NewDispatcher([]Entry{entry})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	if _, err := d.Reload([]Entry{}); err == nil {
		t.Errorf("Reload with empty entries should fail")
	}
	if _, err := d.Reload(nil); err == nil {
		t.Errorf("Reload with nil entries should fail")
	}
}

func TestDispatcher_Reload_ReplacesEntries(t *testing.T) {
	oldEntry, oldStore := makeEntry(t, "old", "user:*")
	d, err := NewDispatcher([]Entry{oldEntry})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	newEntry, newStore := makeEntry(t, "new", "user:*")
	old, err := d.Reload([]Entry{newEntry})
	if err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if len(old) != 1 || old[0].Policy.Name != "old" {
		t.Errorf("expected Reload to return the displaced entry, got %+v", old)
	}

	if _, err := d.Check(context.Background(), "user:alice"); err != nil {
		t.Fatalf("Check: %v", err)
	}
	if oldStore.calls.Load() != 0 {
		t.Errorf("old limiter should be detached, got %d calls", oldStore.calls.Load())
	}
	if newStore.calls.Load() != 1 {
		t.Errorf("new limiter should receive the call, got %d", newStore.calls.Load())
	}
}

func TestDispatcher_Reload_CopiesEntriesDefensively(t *testing.T) {
	// The dispatcher should snapshot the entries slice — mutating the caller's
	// slice after Reload must not affect what the dispatcher sees.
	first, firstStore := makeEntry(t, "first", "user:*")
	second, secondStore := makeEntry(t, "second", "org:*")

	entries := []Entry{first, second}
	d, err := NewDispatcher(entries)
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	// Stomp on the caller's slice — flip the order.
	entries[0], entries[1] = entries[1], entries[0]

	// Dispatcher should still route per the original order.
	if _, err := d.Check(context.Background(), "user:alice"); err != nil {
		t.Fatalf("Check: %v", err)
	}
	if firstStore.calls.Load() != 1 {
		t.Errorf("first store calls: want 1, got %d (caller-slice mutation leaked)", firstStore.calls.Load())
	}
	if secondStore.calls.Load() != 0 {
		t.Errorf("second store should not have been called, got %d", secondStore.calls.Load())
	}
}

func TestDispatcher_ConcurrentCheckAndReload(t *testing.T) {
	// Race-detector test: concurrent Check and Reload must be safe.
	// atomic.Pointer.Load/Store provides the swap; we verify no data race
	// and that every Check sees a coherent entries slice.
	initial, _ := makeEntry(t, "v0", "*")
	d, err := NewDispatcher([]Entry{initial})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	const readers = 8
	const reloaders = 2
	const reloadIterations = 200

	stop := make(chan struct{})
	var readersWG, reloadersWG sync.WaitGroup

	for r := range readers {
		readersWG.Add(1)
		go func(id int) {
			defer readersWG.Done()
			ctx := context.Background()
			for {
				select {
				case <-stop:
					return
				default:
					if _, err := d.Check(ctx, "anything"); err != nil {
						t.Errorf("reader %d: unexpected Check error: %v", id, err)
						return
					}
				}
			}
		}(r)
	}

	for r := range reloaders {
		reloadersWG.Add(1)
		go func(id int) {
			defer reloadersWG.Done()
			for i := range reloadIterations {
				e, _ := makeEntry(t, "reloader", "*")
				if _, err := d.Reload([]Entry{e}); err != nil {
					t.Errorf("reloader %d iter %d: %v", id, i, err)
					return
				}
			}
		}(r)
	}

	reloadersWG.Wait()
	close(stop)
	readersWG.Wait()
}
