package ratelimit

import (
	"context"
	"errors"
	"log/slog"

	"aegis-proxy/internal/config"
)

// ErrLimiterUnavailable is returned when Redis fails and failure_mode is fail_closed.
var ErrLimiterUnavailable = errors.New("rate limiter backend unavailable")

// ResilientLimiter wraps a primary distributed Limiter (Redis) with configurable
// Fail-Open, Fail-Closed, or Local-Fallback degradation when Redis errors/times out.
type ResilientLimiter struct {
	routeID     string
	limit       int
	primary     Limiter
	fallback    Limiter
	failureMode config.RateLimitFailureMode
	logger      *slog.Logger
}

// NewResilientLimiter constructs a limiter with Redis outage handling.
func NewResilientLimiter(
	routeID string,
	limit int,
	primary Limiter,
	fallback Limiter,
	failureMode config.RateLimitFailureMode,
	logger *slog.Logger,
) *ResilientLimiter {
	if logger == nil {
		logger = slog.Default()
	}
	return &ResilientLimiter{
		routeID:     routeID,
		limit:       limit,
		primary:     primary,
		fallback:    fallback,
		failureMode: failureMode,
		logger:      logger,
	}
}

// Allow evaluates the primary limiter, falling back according to FailureMode on error.
func (r *ResilientLimiter) Allow(ctx context.Context, key string) (Decision, error) {
	if r.primary != nil {
		decision, err := r.primary.Allow(ctx, key)
		if err == nil {
			return decision, nil
		}
		r.logger.Warn("distributed rate limiter failed; applying failure policy",
			"route_id", r.routeID,
			"failure_mode", r.failureMode,
			"error", err,
		)
	}

	switch r.failureMode {
	case config.FailureModeFailOpen:
		return Decision{
			Allowed:   true,
			Limit:     r.limit,
			Remaining: r.limit,
			Source:    "fail-open",
		}, nil
	case config.FailureModeLocalFallback:
		if r.fallback != nil {
			return r.fallback.Allow(ctx, key)
		}
		return Decision{}, ErrLimiterUnavailable
	case config.FailureModeFailClosed:
		return Decision{}, ErrLimiterUnavailable
	default:
		return Decision{}, ErrLimiterUnavailable
	}
}
