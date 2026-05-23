package dispatcher

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/dominik-matic/heimdallr/internal/metrics"
	"github.com/dominik-matic/heimdallr/internal/policy"
	"github.com/dominik-matic/heimdallr/internal/ratelimit"
)

var ErrNoMatchingPolicy = errors.New("no matching policy")

type Entry struct {
	Policy  policy.Policy
	Limiter *ratelimit.Limiter
}

type Dispatcher struct {
	entries atomic.Pointer[[]Entry]
}

func NewDispatcher(entries []Entry) (*Dispatcher, error) {
	d := &Dispatcher{}
	if _, err := d.Reload(entries); err != nil {
		return nil, err
	}
	return d, nil
}

// Reload validates the new entries and atomically swaps them in. It returns
// the displaced entries (or nil on the first load) so the caller can release
// their resources, e.g. by calling Close on each Limiter.
func (d *Dispatcher) Reload(entries []Entry) ([]Entry, error) {
	if len(entries) == 0 {
		return nil, fmt.Errorf("entries cannot be empty")
	}
	for i, e := range entries {
		if e.Limiter == nil {
			return nil, fmt.Errorf("entry %d (policy %q): nil limiter", i, e.Policy.Name)
		}
	}
	cp := make([]Entry, len(entries))
	copy(cp, entries)
	oldPtr := d.entries.Swap(&cp)
	if oldPtr == nil {
		return nil, nil
	}
	return *oldPtr, nil
}

func (d *Dispatcher) Check(ctx context.Context, key string) (ratelimit.CheckResult, error) {
	entries := *d.entries.Load()
	for _, e := range entries {
		if e.Policy.Matches(key) {
			return e.Limiter.Check(ctx, key)
		}
	}
	metrics.NoMatch.Inc()
	return ratelimit.CheckResult{}, ErrNoMatchingPolicy
}
