package policy

import (
	"path"
	"time"
)

type Policy struct {
	Name      string `yaml:"name"`
	Match     string `yaml:"match"`
	Algorithm string `yaml:"algorithm"`

	FixedWindow    *FixedWindowParams    `yaml:"fixed_window"`
	TokenBucket    *TokenBucketParams    `yaml:"token_bucket"`
	SlidingLog     *SlidingLogParams     `yaml:"sliding_log"`
	SlidingCounter *SlidingCounterParams `yaml:"sliding_counter"`
}

type Duration time.Duration

type FixedWindowParams struct {
	Limit  int64    `yaml:"limit"`
	Window Duration `yaml:"window"`
}

type TokenBucketParams struct {
	Limit      int64   `yaml:"limit"`
	RefillRate float64 `yaml:"refill_rate"`
}

type SlidingLogParams struct {
	Limit  int64    `yaml:"limit"`
	Window Duration `yaml:"window"`
}

type SlidingCounterParams struct {
	Limit  int64    `yaml:"limit"`
	Window Duration `yaml:"window"`
}

func (p *Policy) Matches(key string) bool {
	matched, _ := path.Match(p.Match, key)
	return matched
}
