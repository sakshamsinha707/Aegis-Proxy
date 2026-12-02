package ratelimit

import (
	"context"
	"time"
)

// Decision is the outcome of a single rate-limit evaluation.
type Decision struct {
	Allowed    bool
	Limit      int
	Remaining  int
	RetryAfter time.Duration
	Source     string // "redis", "local-fallback", or "fail-open"
}

// Limiter evaluates whether a request identified by key should be admitted.
type Limiter interface {
	Allow(ctx context.Context, key string) (Decision, error)
}
