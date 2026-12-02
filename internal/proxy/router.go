package proxy

import (
	"sort"
	"strings"

	"aegis-proxy/internal/config"
	"aegis-proxy/internal/ratelimit"
)

// Route binds a normalized path prefix to its load balancer, target pool,
// resilience policies, and distributed rate limiter.
type Route struct {
	ID             string
	PathPrefix     string
	StripPrefix    bool
	PreserveHost   bool
	Balancer       LoadBalancer
	Targets        []*Target
	HealthCheck    config.HealthCheckConfig
	CircuitBreaker config.CircuitBreakerConfig
	RateLimit      config.RateLimitConfig
	Limiter        ratelimit.Limiter
}

// Router is an immutable, concurrency-safe routing table ordered by longest
// path prefix first. Swapping *Router via atomic.Pointer enables lock-free
// config hot-reloads without disrupting in-flight requests.
type Router struct {
	routes []*Route
}

// NewRouter builds an immutable Router sorted from most-specific to least-specific prefix.
func NewRouter(routes []*Route) *Router {
	copied := make([]*Route, len(routes))
	copy(copied, routes)

	sort.Slice(copied, func(i, j int) bool {
		if len(copied[i].PathPrefix) != len(copied[j].PathPrefix) {
			return len(copied[i].PathPrefix) > len(copied[j].PathPrefix)
		}
		return copied[i].PathPrefix < copied[j].PathPrefix
	})

	return &Router{routes: copied}
}

// Match returns the most specific route matching requestPath, or nil if none match.
func (r *Router) Match(requestPath string) *Route {
	for _, route := range r.routes {
		if matchPrefix(requestPath, route.PathPrefix) {
			return route
		}
	}
	return nil
}

// Routes returns a defensive copy of the configured routes.
func (r *Router) Routes() []*Route {
	out := make([]*Route, len(r.routes))
	copy(out, r.routes)
	return out
}

// matchPrefix performs segment-boundary prefix matching so "/api/v1/user"
// does not accidentally match "/api/v1/users".
func matchPrefix(path, prefix string) bool {
	if prefix == "/" {
		return strings.HasPrefix(path, "/")
	}
	normalized := strings.TrimRight(prefix, "/")
	if path == normalized {
		return true
	}
	return strings.HasPrefix(path, normalized+"/")
}

// stripPathPrefix removes the matched prefix while preserving a leading slash.
func stripPathPrefix(path, prefix string) string {
	if prefix == "/" {
		return path
	}
	normalized := strings.TrimRight(prefix, "/")
	trimmed := strings.TrimPrefix(path, normalized)
	if trimmed == "" {
		return "/"
	}
	if !strings.HasPrefix(trimmed, "/") {
		return "/" + trimmed
	}
	return trimmed
}
