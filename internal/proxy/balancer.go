package proxy

import (
	"net/http/httputil"
	"net/url"
	"sync/atomic"

	"aegis-proxy/internal/breaker"
)

// Target represents a single upstream backend instance and its runtime state.
type Target struct {
	URL         *url.URL
	Weight      int
	Breaker     *breaker.CircuitBreaker
	healthy     atomic.Bool
	activeConns atomic.Int64
	proxy       *httputil.ReverseProxy
}

// NewTarget constructs a healthy Target wrapping an upstream URL and pre-built ReverseProxy.
func NewTarget(u *url.URL, weight int, rp *httputil.ReverseProxy, cb *breaker.CircuitBreaker) *Target {
	if weight <= 0 {
		weight = 1
	}
	t := &Target{
		URL:     u,
		Weight:  weight,
		Breaker: cb,
		proxy:   rp,
	}
	t.healthy.Store(true)
	return t
}

// IsHealthy reports whether the target passed active health checks.
func (t *Target) IsHealthy() bool {
	return t.healthy.Load()
}

// IsAvailable reports whether the target is both healthy and its circuit breaker
// is closed or ready for a half-open probe.
func (t *Target) IsAvailable() bool {
	if !t.IsHealthy() {
		return false
	}
	if t.Breaker != nil && !t.Breaker.CanAttempt() {
		return false
	}
	return true
}

// SetHealthy updates the target's health state.
func (t *Target) SetHealthy(healthy bool) {
	t.healthy.Store(healthy)
}

// ActiveConns returns the current number of in-flight requests to this target.
func (t *Target) ActiveConns() int64 {
	return t.activeConns.Load()
}

// Acquire increments the in-flight request counter and returns a release func.
func (t *Target) Acquire() func() {
	t.activeConns.Add(1)
	return func() {
		t.activeConns.Add(-1)
	}
}

// LoadBalancer selects the next healthy upstream target for a request.
type LoadBalancer interface {
	Next() *Target
}

// RoundRobinBalancer distributes requests sequentially across healthy targets
// using a lock-free atomic counter.
type RoundRobinBalancer struct {
	targets []*Target
	cursor  atomic.Uint64
}

// NewRoundRobinBalancer creates a lock-free round-robin balancer.
func NewRoundRobinBalancer(targets []*Target) *RoundRobinBalancer {
	return &RoundRobinBalancer{targets: targets}
}

// Next picks the next available target evenly across healthy nodes, advancing
// the cursor past skipped unhealthy targets so neighbors are not double-loaded.
func (b *RoundRobinBalancer) Next() *Target {
	n := uint64(len(b.targets))
	if n == 0 {
		return nil
	}

	for {
		cur := b.cursor.Load()
		var chosen *Target
		var offset uint64
		for i := uint64(0); i < n; i++ {
			candidate := b.targets[(cur+i)%n]
			if candidate.IsAvailable() {
				chosen = candidate
				offset = i
				break
			}
		}
		if chosen == nil {
			return nil
		}
		if b.cursor.CompareAndSwap(cur, cur+offset+1) {
			return chosen
		}
	}
}

// LeastConnectionsBalancer selects the healthy target with the fewest active
// in-flight requests, rotating the starting index on ties to avoid hot-spotting
// the first element.
type LeastConnectionsBalancer struct {
	targets []*Target
	tieSeed atomic.Uint64
}

// NewLeastConnectionsBalancer creates a lock-free least-connections balancer.
func NewLeastConnectionsBalancer(targets []*Target) *LeastConnectionsBalancer {
	return &LeastConnectionsBalancer{targets: targets}
}

// Next scans healthy targets for the minimum ActiveConns count.
// For typical upstream pool sizes (2-64 targets), a lock-free linear scan over
// contiguous pointers is faster and avoids the mutex contention of a shared heap.
func (b *LeastConnectionsBalancer) Next() *Target {
	n := uint64(len(b.targets))
	if n == 0 {
		return nil
	}

	start := b.tieSeed.Add(1) - 1
	var best *Target
	var bestConns int64

	for i := uint64(0); i < n; i++ {
		candidate := b.targets[(start+i)%n]
		if !candidate.IsAvailable() {
			continue
		}
		conns := candidate.ActiveConns()
		if best == nil || conns < bestConns {
			best = candidate
			bestConns = conns
			if conns == 0 {
				break
			}
		}
	}
	return best
}
