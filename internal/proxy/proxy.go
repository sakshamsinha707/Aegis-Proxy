package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"aegis-proxy/internal/breaker"
	"aegis-proxy/internal/config"
	"aegis-proxy/internal/metrics"
	"aegis-proxy/internal/ratelimit"
)

type attemptOutcomeKey struct{}

type attemptTracker struct {
	breaker *breaker.CircuitBreaker
	ticket  breaker.Ticket
	settled atomic.Bool
}

type statusResponseWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
	bytes       int
}

func (w *statusResponseWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.status = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusResponseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.wroteHeader = true
	}
	n, err := w.ResponseWriter.Write(p)
	w.bytes += n
	return n, err
}

// Unwrap exposes the underlying ResponseWriter so http.ResponseController and
// httputil.ReverseProxy retain access to Flush, Hijack, and deadlines.
func (w *statusResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// Snapshot holds an immutable view of the routing table and outbound transport.
// Swapping Snapshots atomically allows hot-reloading routes and upstreams
// without locking on the request path or dropping active connections.
type Snapshot struct {
	Config      *config.Config
	Router      *Router
	Transport   *http.Transport
	ownedRedis  *redis.Client
	redisClient redis.Scripter
}

// Handler is the top-level L7 reverse proxy http.Handler.
type Handler struct {
	snapshot      atomic.Pointer[Snapshot]
	logger        *slog.Logger
	metrics       *metrics.Registry
	redisOverride redis.Scripter

	healthMu   sync.Mutex
	healthCtx  context.Context
	stopHealth func()
}

// NewHandler builds a Handler initialized from cfg.
func NewHandler(cfg *config.Config, logger *slog.Logger) (*Handler, error) {
	return NewHandlerWithRedis(cfg, nil, logger)
}

// NewHandlerWithRedis builds a Handler using an externally managed Redis Scripter
// when non-nil (useful for sharing a client or injecting a test double).
func NewHandlerWithRedis(cfg *config.Config, rdb redis.Scripter, logger *slog.Logger) (*Handler, error) {
	if logger == nil {
		logger = slog.Default()
	}
	reg := metrics.NewRegistry()
	snap, err := buildSnapshot(cfg, rdb, reg, logger)
	if err != nil {
		return nil, err
	}
	h := &Handler{
		logger:        logger,
		metrics:       reg,
		redisOverride: rdb,
	}
	h.snapshot.Store(snap)
	return h, nil
}

// Metrics returns the Prometheus-compatible metrics Registry for this proxy.
func (h *Handler) Metrics() *metrics.Registry {
	return h.metrics
}

// UpstreamSamples returns point-in-time health and active-connection gauges
// across all routes in the active snapshot.
func (h *Handler) UpstreamSamples() []metrics.UpstreamSample {
	snap := h.snapshot.Load()
	if snap == nil {
		return nil
	}
	var samples []metrics.UpstreamSample
	for _, route := range snap.Router.Routes() {
		for _, t := range route.Targets {
			samples = append(samples, metrics.UpstreamSample{
				RouteID:     route.ID,
				Upstream:    t.URL.Host,
				Healthy:     t.IsHealthy(),
				ActiveConns: t.ActiveConns(),
			})
		}
	}
	return samples
}

// Start begins background active health checks for the active snapshot and
// keeps them running across hot-reloads until ctx is canceled or Stop is called.
func (h *Handler) Start(ctx context.Context) {
	h.healthMu.Lock()
	defer h.healthMu.Unlock()

	if h.stopHealth != nil {
		h.stopHealth()
	}
	h.healthCtx = ctx
	h.stopHealth = startHealthChecks(ctx, h.snapshot.Load(), h.logger)
}

// Stop cancels background health checks, waits for probe goroutines to exit,
// and closes any Redis client owned by the active snapshot.
func (h *Handler) Stop() {
	h.healthMu.Lock()
	stop := h.stopHealth
	h.stopHealth = nil
	h.healthCtx = nil
	h.healthMu.Unlock()

	if stop != nil {
		stop()
	}
	if snap := h.snapshot.Load(); snap != nil && snap.ownedRedis != nil {
		_ = snap.ownedRedis.Close()
	}
}

// Reload atomically replaces the active routing snapshot with a newly built one.
// Idle connections in the retired transport are closed immediately while active
// in-flight requests continue using the old snapshot until they complete.
// If Start was called, health-check goroutines are cleanly restarted for next.
func (h *Handler) Reload(cfg *config.Config) error {
	next, err := buildSnapshot(cfg, h.redisOverride, h.metrics, h.logger)
	if err != nil {
		return err
	}

	h.healthMu.Lock()
	prev := h.snapshot.Swap(next)
	if h.stopHealth != nil {
		h.stopHealth()
		h.stopHealth = nil
	}
	if h.healthCtx != nil && h.healthCtx.Err() == nil {
		h.stopHealth = startHealthChecks(h.healthCtx, next, h.logger)
	}
	h.healthMu.Unlock()

	if prev != nil {
		if prev.Transport != nil {
			// CloseIdleConnections only tears down idle keep-alive sockets; active
			// requests holding references to prev continue uninterrupted.
			prev.Transport.CloseIdleConnections()
		}
		if prev.ownedRedis != nil {
			_ = prev.ownedRedis.Close()
		}
	}
	return nil
}

// CurrentSnapshot returns the active immutable snapshot.
func (h *Handler) CurrentSnapshot() *Snapshot {
	return h.snapshot.Load()
}

// CloseIdleConnections closes idle sockets on the currently active transport.
func (h *Handler) CloseIdleConnections() {
	if snap := h.snapshot.Load(); snap != nil && snap.Transport != nil {
		snap.Transport.CloseIdleConnections()
	}
}

// ServeHTTP enforces route matching, distributed rate limiting, load balancing,
// and per-upstream circuit breaking before proxying to an upstream target.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	sw := &statusResponseWriter{ResponseWriter: w, status: http.StatusOK}

	routeID := ""
	rlSource := ""
	defer func() {
		dur := time.Since(start)
		h.metrics.ObserveRequest(routeID, sw.status, dur)
		h.logger.Info("http_request",
			"method", r.Method,
			"path", r.URL.Path,
			"route_id", routeID,
			"status", sw.status,
			"duration_ms", float64(dur.Microseconds())/1000.0,
			"bytes", sw.bytes,
			"remote_addr", r.RemoteAddr,
			"rate_limit_source", rlSource,
		)
	}()

	snap := h.snapshot.Load()
	route := snap.Router.Match(r.URL.Path)
	if route == nil {
		writeJSONError(sw, http.StatusNotFound, "no matching route")
		return
	}
	routeID = route.ID

	if route.Limiter != nil {
		identity := ratelimit.ExtractIdentity(r, route.RateLimit)
		rlKey := ratelimit.FormatRedisKey(route.ID, route.RateLimit.Algorithm, identity)

		decision, err := route.Limiter.Allow(r.Context(), rlKey)
		if err != nil {
			rlSource = "fail-closed"
			h.metrics.ObserveRateLimit(route.ID, "error", "fail-closed")
			sw.Header().Set("X-Aegis-RateLimit-Source", "fail-closed")
			writeJSONError(sw, http.StatusServiceUnavailable, "rate limiter unavailable")
			return
		}

		rlSource = decision.Source
		sw.Header().Set("X-RateLimit-Limit", strconv.Itoa(decision.Limit))
		sw.Header().Set("X-RateLimit-Remaining", strconv.Itoa(decision.Remaining))
		sw.Header().Set("X-Aegis-RateLimit-Source", decision.Source)

		if !decision.Allowed {
			h.metrics.ObserveRateLimit(route.ID, "denied", decision.Source)
			retrySec := int(math.Ceil(decision.RetryAfter.Seconds()))
			if retrySec < 1 {
				retrySec = 1
			}
			sw.Header().Set("Retry-After", strconv.Itoa(retrySec))
			writeJSONError(sw, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		h.metrics.ObserveRateLimit(route.ID, "allowed", decision.Source)
	}

	target := route.Balancer.Next()
	if target == nil {
		if hasHealthyTarget(route.Targets) {
			sw.Header().Set("X-Aegis-Circuit", "open")
			h.logger.Warn("all healthy upstreams blocked by open circuit breakers",
				"route_id", route.ID,
				"path", r.URL.Path,
			)
			writeJSONError(sw, http.StatusServiceUnavailable, "upstream circuit breaker open")
			return
		}
		h.logger.Warn("no healthy upstream targets", "route_id", route.ID, "path", r.URL.Path)
		writeJSONError(sw, http.StatusServiceUnavailable, "no healthy upstream targets")
		return
	}

	req := r
	if target.Breaker != nil {
		ticket, err := target.Breaker.Allow()
		if err != nil {
			sw.Header().Set("X-Aegis-Circuit", "open")
			writeJSONError(sw, http.StatusServiceUnavailable, "upstream circuit breaker open")
			return
		}
		tracker := &attemptTracker{
			breaker: target.Breaker,
			ticket:  ticket,
		}
		// Release any unsettled half-open probe slot if ServeHTTP aborts.
		defer func() {
			if tracker.settled.CompareAndSwap(false, true) {
				tracker.breaker.Cancel(tracker.ticket)
			}
		}()
		req = r.WithContext(context.WithValue(r.Context(), attemptOutcomeKey{}, tracker))
	}

	release := target.Acquire()
	defer release()

	sw.Header().Set("X-Aegis-Route", route.ID)
	target.proxy.ServeHTTP(sw, req)
}

func hasHealthyTarget(targets []*Target) bool {
	for _, t := range targets {
		if t.IsHealthy() {
			return true
		}
	}
	return false
}

func buildSnapshot(cfg *config.Config, rdbOverride redis.Scripter, reg *metrics.Registry, logger *slog.Logger) (*Snapshot, error) {
	transport := newTransport(cfg.Transport)

	var ownedRedis *redis.Client
	redisClient := rdbOverride
	if redisClient == nil && cfg.Redis.Enabled {
		ownedRedis = redis.NewClient(&redis.Options{
			Addr:         cfg.Redis.Addr,
			Password:     cfg.Redis.Password,
			DB:           cfg.Redis.DB,
			PoolSize:     cfg.Redis.PoolSize,
			MinIdleConns: cfg.Redis.MinIdleConns,
			DialTimeout:  cfg.Redis.DialTimeout.Duration,
			ReadTimeout:  cfg.Redis.CommandTimeout.Duration,
			WriteTimeout: cfg.Redis.CommandTimeout.Duration,
		})
		redisClient = ownedRedis

		// Best-effort SCRIPT LOAD warmup: if Redis is temporarily down at boot,
		// go-redis automatically falls back to EVAL once Redis recovers.
		warmCtx, cancel := context.WithTimeout(context.Background(), cfg.Redis.DialTimeout.Duration)
		if err := ratelimit.WarmupScripts(warmCtx, redisClient); err != nil {
			logger.Warn("redis lua script warmup failed; will fallback on demand", "error", err)
		}
		cancel()
	}

	routes := make([]*Route, 0, len(cfg.Routes))
	for _, rCfg := range cfg.Routes {
		targets := make([]*Target, 0, len(rCfg.Upstreams))
		for _, uCfg := range rCfg.Upstreams {
			parsed, err := url.Parse(uCfg.URL)
			if err != nil {
				if ownedRedis != nil {
					_ = ownedRedis.Close()
				}
				return nil, fmt.Errorf("route %q parse upstream %q: %w", rCfg.ID, uCfg.URL, err)
			}

			var cb *breaker.CircuitBreaker
			if rCfg.CircuitBreaker.Enabled {
				cb = breaker.New(breaker.Options{
					Name:                rCfg.ID + "/" + parsed.Host,
					FailureThreshold:    rCfg.CircuitBreaker.FailureThreshold,
					SuccessThreshold:    rCfg.CircuitBreaker.SuccessThreshold,
					OpenTimeout:         rCfg.CircuitBreaker.OpenTimeout.Duration,
					HalfOpenMaxRequests: rCfg.CircuitBreaker.HalfOpenMaxRequests,
					OnStateChange: func(name string, from, to breaker.State) {
						reg.ObserveBreakerTrip(name, to.String())
						logger.Warn("circuit breaker state transition",
							"breaker", name,
							"from", from.String(),
							"to", to.String(),
						)
					},
				})
			}

			rp := newReverseProxy(parsed, rCfg, transport, logger)
			targets = append(targets, NewTarget(parsed, uCfg.Weight, rp, cb))
		}

		var balancer LoadBalancer
		switch rCfg.Strategy {
		case config.StrategyLeastConnections:
			balancer = NewLeastConnectionsBalancer(targets)
		case config.StrategyRoundRobin:
			balancer = NewRoundRobinBalancer(targets)
		default:
			if ownedRedis != nil {
				_ = ownedRedis.Close()
			}
			return nil, fmt.Errorf("route %q: unsupported strategy %q", rCfg.ID, rCfg.Strategy)
		}

		limiter, err := buildRouteLimiter(rCfg, cfg.Redis, redisClient, logger)
		if err != nil {
			if ownedRedis != nil {
				_ = ownedRedis.Close()
			}
			return nil, err
		}

		routes = append(routes, &Route{
			ID:             rCfg.ID,
			PathPrefix:     rCfg.PathPrefix,
			StripPrefix:    rCfg.StripPrefix,
			PreserveHost:   rCfg.PreserveHost,
			Balancer:       balancer,
			Targets:        targets,
			HealthCheck:    rCfg.HealthCheck,
			CircuitBreaker: rCfg.CircuitBreaker,
			RateLimit:      rCfg.RateLimit,
			Limiter:        limiter,
		})
	}

	return &Snapshot{
		Config:      cfg,
		Router:      NewRouter(routes),
		Transport:   transport,
		ownedRedis:  ownedRedis,
		redisClient: redisClient,
	}, nil
}

func buildRouteLimiter(
	rCfg config.RouteConfig,
	redisCfg config.RedisConfig,
	redisClient redis.Scripter,
	logger *slog.Logger,
) (ratelimit.Limiter, error) {
	if !rCfg.RateLimit.Enabled {
		return nil, nil
	}

	var primary ratelimit.Limiter
	var fallback ratelimit.Limiter
	var limitVal int

	switch rCfg.RateLimit.Algorithm {
	case config.AlgorithmTokenBucket:
		limitVal = rCfg.RateLimit.Capacity
		if redisClient != nil {
			primary = ratelimit.NewRedisTokenBucket(
				redisClient,
				rCfg.RateLimit.Capacity,
				rCfg.RateLimit.RefillRate,
				redisCfg.CommandTimeout.Duration,
			)
		}
		if rCfg.RateLimit.FailureMode == config.FailureModeLocalFallback {
			fallback = ratelimit.NewLocalTokenBucket(rCfg.RateLimit.Capacity, rCfg.RateLimit.RefillRate, nil)
		}
	case config.AlgorithmSlidingWindow:
		limitVal = rCfg.RateLimit.Limit
		if redisClient != nil {
			primary = ratelimit.NewRedisSlidingWindow(
				redisClient,
				rCfg.RateLimit.Limit,
				rCfg.RateLimit.Window.Duration,
				redisCfg.CommandTimeout.Duration,
			)
		}
		if rCfg.RateLimit.FailureMode == config.FailureModeLocalFallback {
			fallback = ratelimit.NewLocalSlidingWindow(rCfg.RateLimit.Limit, rCfg.RateLimit.Window.Duration, nil)
		}
	default:
		return nil, fmt.Errorf("route %q: unsupported rate_limit algorithm %q", rCfg.ID, rCfg.RateLimit.Algorithm)
	}

	return ratelimit.NewResilientLimiter(
		rCfg.ID,
		limitVal,
		primary,
		fallback,
		rCfg.RateLimit.FailureMode,
		logger,
	), nil
}

func newTransport(tc config.TransportConfig) *http.Transport {
	dialer := &net.Dialer{
		Timeout:   tc.DialTimeout.Duration,
		KeepAlive: tc.KeepAlive.Duration,
	}
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          tc.MaxIdleConns,
		MaxIdleConnsPerHost:   tc.MaxIdleConnsPerHost,
		MaxConnsPerHost:       tc.MaxConnsPerHost,
		IdleConnTimeout:       tc.IdleConnTimeout.Duration,
		TLSHandshakeTimeout:   tc.TLSHandshakeTimeout.Duration,
		ResponseHeaderTimeout: tc.ResponseHeaderTimeout.Duration,
		ExpectContinueTimeout: tc.ExpectContinueTimeout.Duration,
	}
}

func newReverseProxy(
	targetURL *url.URL,
	routeCfg config.RouteConfig,
	transport *http.Transport,
	logger *slog.Logger,
) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Transport: transport,
		// Rewrite (Go 1.20+) replaces the legacy Director hook. Crucially,
		// ReverseProxy strips untrusted inbound X-Forwarded-* headers before
		// invoking Rewrite, preventing client IP/proto spoofing.
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(targetURL)
			if routeCfg.StripPrefix {
				stripped := stripPathPrefix(pr.In.URL.Path, routeCfg.PathPrefix)
				pr.Out.URL.Path = joinURLPath(targetURL.Path, stripped)
				pr.Out.URL.RawPath = ""
			}
			if routeCfg.PreserveHost {
				pr.Out.Host = pr.In.Host
			}
			pr.SetXForwarded()
		},
		// ModifyResponse runs only when the upstream returned an HTTP response.
		// 5xx responses trip the circuit breaker; 2xx/3xx/4xx count as upstream health.
		ModifyResponse: func(resp *http.Response) error {
			if tracker, ok := resp.Request.Context().Value(attemptOutcomeKey{}).(*attemptTracker); ok && tracker != nil {
				if tracker.settled.CompareAndSwap(false, true) {
					if resp.StatusCode >= http.StatusInternalServerError {
						tracker.breaker.RecordFailure(tracker.ticket)
					} else {
						tracker.breaker.RecordSuccess(tracker.ticket)
					}
				}
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			tracker, _ := r.Context().Value(attemptOutcomeKey{}).(*attemptTracker)

			if errors.Is(err, context.Canceled) {
				if tracker != nil && tracker.settled.CompareAndSwap(false, true) {
					tracker.breaker.Cancel(tracker.ticket)
				}
				logger.Debug("downstream client canceled request",
					"route_id", routeCfg.ID,
					"method", r.Method,
					"path", r.URL.Path,
				)
				return
			}

			if tracker != nil && tracker.settled.CompareAndSwap(false, true) {
				tracker.breaker.RecordFailure(tracker.ticket)
			}

			var netErr net.Error
			if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
				logger.Warn("upstream request timed out",
					"route_id", routeCfg.ID,
					"upstream", targetURL.Host,
					"method", r.Method,
					"path", r.URL.Path,
					"error", err,
				)
				writeJSONError(w, http.StatusGatewayTimeout, "upstream request timed out")
				return
			}

			logger.Error("upstream proxy error",
				"route_id", routeCfg.ID,
				"upstream", targetURL.Host,
				"method", r.Method,
				"path", r.URL.Path,
				"error", err,
			)
			writeJSONError(w, http.StatusBadGateway, "upstream unavailable")
		},
	}
}

func joinURLPath(basePath, reqPath string) string {
	if basePath == "" || basePath == "/" {
		if strings.HasPrefix(reqPath, "/") {
			return reqPath
		}
		return "/" + reqPath
	}
	b := strings.TrimRight(basePath, "/")
	p := strings.TrimLeft(reqPath, "/")
	if p == "" {
		return b
	}
	return b + "/" + p
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error": msg,
	})
}
