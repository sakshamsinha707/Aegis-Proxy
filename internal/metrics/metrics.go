package metrics

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// defaultBuckets defines Prometheus-style latency histogram upper bounds (seconds).
var defaultBuckets = []float64{
	0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
}

type histogram struct {
	buckets []atomic.Uint64 // len(defaultBuckets) + 1 (+Inf)
	sumNS   atomic.Uint64
	count   atomic.Uint64
}

func newHistogram() *histogram {
	return &histogram{
		buckets: make([]atomic.Uint64, len(defaultBuckets)+1),
	}
}

func (h *histogram) observe(d time.Duration) {
	sec := d.Seconds()
	for i, bound := range defaultBuckets {
		if sec <= bound {
			h.buckets[i].Add(1)
		}
	}
	h.buckets[len(defaultBuckets)].Add(1)
	if d > 0 {
		h.sumNS.Add(uint64(d.Nanoseconds()))
	}
	h.count.Add(1)
}

// UpstreamSample represents a point-in-time health and load gauge for an upstream.
type UpstreamSample struct {
	RouteID     string
	Upstream    string
	Healthy     bool
	ActiveConns int64
}

// Registry is a zero-dependency, concurrency-safe Prometheus text-format
// metrics collector for HTTP requests, latency histograms, rate limiting,
// and circuit breaker transitions.
type Registry struct {
	mu           sync.RWMutex
	reqCounters  map[string]*atomic.Uint64
	rlCounters   map[string]*atomic.Uint64
	cbTrips      map[string]*atomic.Uint64
	histograms   map[string]*histogram
}

// NewRegistry initializes an empty metrics Registry.
func NewRegistry() *Registry {
	return &Registry{
		reqCounters: make(map[string]*atomic.Uint64),
		rlCounters:  make(map[string]*atomic.Uint64),
		cbTrips:     make(map[string]*atomic.Uint64),
		histograms:  make(map[string]*histogram),
	}
}

// ObserveRequest records an HTTP response status and latency for a route.
func (r *Registry) ObserveRequest(routeID string, status int, duration time.Duration) {
	if routeID == "" {
		routeID = "unmatched"
	}
	reqKey := fmt.Sprintf("route=%q,status=%q", routeID, fmt.Sprintf("%d", status))
	r.getOrCreateCounter(r.reqCounters, reqKey).Add(1)
	r.getOrCreateHistogram(routeID).observe(duration)
}

// ObserveRateLimit records a rate-limiter decision outcome and source.
func (r *Registry) ObserveRateLimit(routeID, outcome, source string) {
	key := fmt.Sprintf("route=%q,outcome=%q,source=%q", routeID, outcome, source)
	r.getOrCreateCounter(r.rlCounters, key).Add(1)
}

// ObserveBreakerTrip records a circuit breaker state transition.
func (r *Registry) ObserveBreakerTrip(breakerName, toState string) {
	key := fmt.Sprintf("breaker=%q,to_state=%q", breakerName, toState)
	r.getOrCreateCounter(r.cbTrips, key).Add(1)
}

func (r *Registry) getOrCreateCounter(m map[string]*atomic.Uint64, key string) *atomic.Uint64 {
	r.mu.RLock()
	c, ok := m[key]
	r.mu.RUnlock()
	if ok {
		return c
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok = m[key]; ok {
		return c
	}
	c = &atomic.Uint64{}
	m[key] = c
	return c
}

func (r *Registry) getOrCreateHistogram(routeID string) *histogram {
	r.mu.RLock()
	h, ok := r.histograms[routeID]
	r.mu.RUnlock()
	if ok {
		return h
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if h, ok = r.histograms[routeID]; ok {
		return h
	}
	h = newHistogram()
	r.histograms[routeID] = h
	return h
}

// Handler returns an http.Handler serving Prometheus 0.0.4 exposition text.
func (r *Registry) Handler(upstreamSampler func() []UpstreamSample) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		var b strings.Builder

		writeCounterFamily(&b,
			"aegis_http_requests_total",
			"Total HTTP requests processed by route and status code.",
			r.snapshotCounters(r.reqCounters),
		)

		r.writeHistograms(&b)

		writeCounterFamily(&b,
			"aegis_rate_limit_decisions_total",
			"Total distributed rate limiter decisions by route, outcome, and source.",
			r.snapshotCounters(r.rlCounters),
		)

		writeCounterFamily(&b,
			"aegis_circuit_breaker_transitions_total",
			"Total circuit breaker state transitions.",
			r.snapshotCounters(r.cbTrips),
		)

		if upstreamSampler != nil {
			samples := upstreamSampler()
			if len(samples) > 0 {
				b.WriteString("# HELP aegis_upstream_healthy Upstream health status (1=healthy, 0=unhealthy).\n")
				b.WriteString("# TYPE aegis_upstream_healthy gauge\n")
				for _, s := range samples {
					val := 0
					if s.Healthy {
						val = 1
					}
					fmt.Fprintf(&b, "aegis_upstream_healthy{route=%q,upstream=%q} %d\n", s.RouteID, s.Upstream, val)
				}
				b.WriteString("# HELP aegis_upstream_active_connections Current in-flight connections per upstream.\n")
				b.WriteString("# TYPE aegis_upstream_active_connections gauge\n")
				for _, s := range samples {
					fmt.Fprintf(&b, "aegis_upstream_active_connections{route=%q,upstream=%q} %d\n", s.RouteID, s.Upstream, s.ActiveConns)
				}
			}
		}

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(b.String()))
	})
}

type counterSnapshot struct {
	labels string
	value  uint64
}

func (r *Registry) snapshotCounters(m map[string]*atomic.Uint64) []counterSnapshot {
	r.mu.RLock()
	out := make([]counterSnapshot, 0, len(m))
	for labels, ptr := range m {
		out = append(out, counterSnapshot{labels: labels, value: ptr.Load()})
	}
	r.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool {
		return out[i].labels < out[j].labels
	})
	return out
}

func (r *Registry) writeHistograms(b *strings.Builder) {
	r.mu.RLock()
	routes := make([]string, 0, len(r.histograms))
	hists := make(map[string]*histogram, len(r.histograms))
	for k, h := range r.histograms {
		routes = append(routes, k)
		hists[k] = h
	}
	r.mu.RUnlock()

	if len(routes) == 0 {
		return
	}
	sort.Strings(routes)

	b.WriteString("# HELP aegis_http_request_duration_seconds HTTP request latency histogram in seconds.\n")
	b.WriteString("# TYPE aegis_http_request_duration_seconds histogram\n")

	for _, routeID := range routes {
		h := hists[routeID]
		for i, bound := range defaultBuckets {
			fmt.Fprintf(b, "aegis_http_request_duration_seconds_bucket{route=%q,le=\"%g\"} %d\n",
				routeID, bound, h.buckets[i].Load())
		}
		fmt.Fprintf(b, "aegis_http_request_duration_seconds_bucket{route=%q,le=\"+Inf\"} %d\n",
			routeID, h.buckets[len(defaultBuckets)].Load())
		fmt.Fprintf(b, "aegis_http_request_duration_seconds_sum{route=%q} %.6f\n",
			routeID, float64(h.sumNS.Load())/1e9)
		fmt.Fprintf(b, "aegis_http_request_duration_seconds_count{route=%q} %d\n",
			routeID, h.count.Load())
	}
}

func writeCounterFamily(b *strings.Builder, name, help string, items []counterSnapshot) {
	if len(items) == 0 {
		return
	}
	fmt.Fprintf(b, "# HELP %s %s\n", name, help)
	fmt.Fprintf(b, "# TYPE %s counter\n", name)
	for _, it := range items {
		fmt.Fprintf(b, "%s{%s} %d\n", name, it.labels, it.value)
	}
}
