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
	if err := d.Reload(entries); err != nil {
		return nil, err
	}
	return d, nil
}

func (d *Dispatcher) Reload(entries []Entry) error {
	if len(entries) == 0 {
		return fmt.Errorf("entries cannot be empty")
	}
	for i, e := range entries {
		if e.Limiter == nil {
			return fmt.Errorf("entry %d (policy %q): nil limiter", i, e.Policy.Name)
		}
	}
	cp := make([]Entry, len(entries))
	copy(cp, entries)
	d.entries.Store(&cp)
	return nil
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
