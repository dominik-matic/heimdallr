package service

import "context"

type Limiter struct {
}

func (l *Limiter) Check(ctx context.Context, key string) (bool, int64, int64, int64, error) {
	return true, 1, 1, 1, nil
}
