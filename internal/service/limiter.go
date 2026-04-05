package service

import "context"

type Limiter struct {
}

func (l *Limiter) Check(ctx context.Context, key string, limit int64, windowSec int64) (bool, int64, error) {
	return true, 1, nil
}
