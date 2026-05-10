package dispatcher

import (
	"context"

	"github.com/dominik-matic/heimdallr/internal/ratelimit"
)

type Dispatcher struct {
	limiter ratelimit.Limiter
}

func NewDispatcher(limiter ratelimit.Limiter) *Dispatcher {
	return &Dispatcher{limiter: limiter}

}

func (d *Dispatcher) Check(ctx context.Context, key string) (ratelimit.CheckResult, error) {
	return d.limiter.Check(ctx, key)
}

var _ ratelimit.Limiter = (*Dispatcher)(nil)
