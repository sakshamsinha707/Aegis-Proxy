package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"
)

// Duration wraps time.Duration so JSON configs can use human-readable strings
// such as "5s", "250ms", or "2m" instead of raw integer nanoseconds.
type Duration struct {
	time.Duration
}

// UnmarshalJSON parses a JSON string (e.g. "5s") or numeric nanoseconds into Duration.
func (d *Duration) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || string(b) == "null" {
		return nil
	}
	if b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		if s == "" {
			d.Duration = 0
			return nil
		}
		parsed, err := time.ParseDuration(s)
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", s, err)
		}
		d.Duration = parsed
		return nil
	}
	var ns int64
	if err := json.Unmarshal(b, &ns); err != nil {
		return fmt.Errorf("duration must be a string or integer nanoseconds: %w", err)
	}
	d.Duration = time.Duration(ns)
	return nil
}

// MarshalJSON serializes Duration as a human-readable string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.Duration.String())
}

// LoadBalancerStrategy defines how requests are distributed across upstream targets.
type LoadBalancerStrategy string

const (
	StrategyRoundRobin       LoadBalancerStrategy = "round_robin"
	StrategyLeastConnections LoadBalancerStrategy = "least_connections"
)

// RateLimitAlgorithm selects the distributed Redis rate-limiting algorithm.
type RateLimitAlgorithm string

const (
	AlgorithmTokenBucket   RateLimitAlgorithm = "token_bucket"
	AlgorithmSlidingWindow RateLimitAlgorithm = "sliding_window"
)

// RateLimitFailureMode defines behavior when Redis is unreachable or times out.
type RateLimitFailureMode string

const (
	FailureModeFailOpen      RateLimitFailureMode = "fail_open"
	FailureModeFailClosed    RateLimitFailureMode = "fail_closed"
	FailureModeLocalFallback RateLimitFailureMode = "local_fallback"
)

// RateLimitKeyStrategy determines how a client identity is extracted.
type RateLimitKeyStrategy string

const (
	KeyStrategyIP     RateLimitKeyStrategy = "ip"
	KeyStrategyAPIKey RateLimitKeyStrategy = "api_key"
	KeyStrategyHeader RateLimitKeyStrategy = "header"
)

// Config is the root configuration for the L7 reverse proxy.
type Config struct {
	Server    ServerConfig    `json:"server"`
	Admin     AdminConfig     `json:"admin"`
	Transport TransportConfig `json:"transport"`
	Redis     RedisConfig     `json:"redis"`
	Routes    []RouteConfig   `json:"routes"`
}

// AdminConfig configures the isolated observability and profiling endpoint.
// Keeping /metrics and /debug/pprof on a separate listener prevents exposing
// internal runtime profiles on the public proxy port.
type AdminConfig struct {
	Enabled        bool   `json:"enabled"`
	ListenAddr     string `json:"listen_addr"`
	MetricsEnabled bool   `json:"metrics_enabled"`
	PprofEnabled   bool   `json:"pprof_enabled"`
	AuthToken      string `json:"auth_token,omitempty"`
}

// RedisConfig configures the Redis connection pool and bounded command timeouts.
type RedisConfig struct {
	Enabled        bool     `json:"enabled"`
	Addr           string   `json:"addr"`
	Password       string   `json:"password,omitempty"`
	DB             int      `json:"db"`
	PoolSize       int      `json:"pool_size"`
	MinIdleConns   int      `json:"min_idle_conns"`
	DialTimeout    Duration `json:"dial_timeout"`
	CommandTimeout Duration `json:"command_timeout"`
}

// RateLimitConfig defines per-route distributed rate limiting policy.
type RateLimitConfig struct {
	Enabled           bool                 `json:"enabled"`
	Algorithm         RateLimitAlgorithm   `json:"algorithm"`
	KeyBy             RateLimitKeyStrategy `json:"key_by"`
	HeaderName        string               `json:"header_name,omitempty"`
	TrustProxyHeaders bool                 `json:"trust_proxy_headers"`
	FailureMode       RateLimitFailureMode `json:"failure_mode"`

	// Token Bucket parameters
	Capacity   int     `json:"capacity,omitempty"`
	RefillRate float64 `json:"refill_rate,omitempty"`

	// Sliding Window parameters
	Limit  int      `json:"limit,omitempty"`
	Window Duration `json:"window,omitempty"`
}

// ServerConfig configures the inbound HTTP listener and its slowloris/idle protections.
type ServerConfig struct {
	ListenAddr        string   `json:"listen_addr"`
	ReadHeaderTimeout Duration `json:"read_header_timeout"`
	ReadTimeout       Duration `json:"read_timeout"`
	WriteTimeout      Duration `json:"write_timeout"`
	IdleTimeout       Duration `json:"idle_timeout"`
	ShutdownTimeout   Duration `json:"shutdown_timeout"`
	MaxHeaderBytes    int      `json:"max_header_bytes"`
	ReloadInterval    Duration `json:"reload_interval"`
}

// TransportConfig configures the outbound http.Transport connection pool and timeouts.
type TransportConfig struct {
	DialTimeout           Duration `json:"dial_timeout"`
	KeepAlive             Duration `json:"keep_alive"`
	TLSHandshakeTimeout   Duration `json:"tls_handshake_timeout"`
	ResponseHeaderTimeout Duration `json:"response_header_timeout"`
	ExpectContinueTimeout Duration `json:"expect_continue_timeout"`
	IdleConnTimeout       Duration `json:"idle_conn_timeout"`
	MaxIdleConns          int      `json:"max_idle_conns"`
	MaxIdleConnsPerHost   int      `json:"max_idle_conns_per_host"`
	MaxConnsPerHost       int      `json:"max_conns_per_host"`
}

// HealthCheckConfig configures active background HTTP probing for a route's upstreams.
type HealthCheckConfig struct {
	Enabled            bool     `json:"enabled"`
	Path               string   `json:"path"`
	Interval           Duration `json:"interval"`
	Timeout            Duration `json:"timeout"`
	UnhealthyThreshold int      `json:"unhealthy_threshold"`
	HealthyThreshold   int      `json:"healthy_threshold"`
}

// CircuitBreakerConfig configures per-upstream failure isolation for a route.
type CircuitBreakerConfig struct {
	Enabled             bool     `json:"enabled"`
	FailureThreshold    int      `json:"failure_threshold"`
	SuccessThreshold    int      `json:"success_threshold"`
	OpenTimeout         Duration `json:"open_timeout"`
	HalfOpenMaxRequests int      `json:"half_open_max_requests"`
}

// RouteConfig maps an HTTP path prefix to a pool of upstream targets.
type RouteConfig struct {
	ID             string               `json:"id"`
	PathPrefix     string               `json:"path_prefix"`
	StripPrefix    bool                 `json:"strip_prefix"`
	PreserveHost   bool                 `json:"preserve_host"`
	Strategy       LoadBalancerStrategy `json:"strategy"`
	Upstreams      []UpstreamConfig     `json:"upstreams"`
	HealthCheck    HealthCheckConfig    `json:"health_check"`
	CircuitBreaker CircuitBreakerConfig `json:"circuit_breaker"`
	RateLimit      RateLimitConfig      `json:"rate_limit"`
}

// UpstreamConfig describes a single backend target.
type UpstreamConfig struct {
	URL    string `json:"url"`
	Weight int    `json:"weight,omitempty"`
}

// Load reads, applies defaults to, and validates a JSON configuration file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}

	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config %q: %w", path, err)
	}

	cfg.applyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate config %q: %w", path, err)
	}

	return &cfg, nil
}

func (c *Config) applyDefaults() {
	if c.Server.ListenAddr == "" {
		c.Server.ListenAddr = ":8080"
	}
	if c.Server.ReadHeaderTimeout.Duration == 0 {
		c.Server.ReadHeaderTimeout.Duration = 5 * time.Second
	}
	if c.Server.ReadTimeout.Duration == 0 {
		c.Server.ReadTimeout.Duration = 30 * time.Second
	}
	if c.Server.WriteTimeout.Duration == 0 {
		c.Server.WriteTimeout.Duration = 30 * time.Second
	}
	if c.Server.IdleTimeout.Duration == 0 {
		c.Server.IdleTimeout.Duration = 120 * time.Second
	}
	if c.Server.ShutdownTimeout.Duration == 0 {
		c.Server.ShutdownTimeout.Duration = 15 * time.Second
	}
	if c.Server.MaxHeaderBytes == 0 {
		c.Server.MaxHeaderBytes = 1 << 20 // 1 MiB
	}
	if c.Server.ReloadInterval.Duration == 0 {
		c.Server.ReloadInterval.Duration = 2 * time.Second
	}

	if c.Admin.ListenAddr == "" {
		c.Admin.ListenAddr = "127.0.0.1:9100"
	}

	if c.Transport.DialTimeout.Duration == 0 {
		c.Transport.DialTimeout.Duration = 3 * time.Second
	}
	if c.Transport.KeepAlive.Duration == 0 {
		c.Transport.KeepAlive.Duration = 30 * time.Second
	}
	if c.Transport.TLSHandshakeTimeout.Duration == 0 {
		c.Transport.TLSHandshakeTimeout.Duration = 5 * time.Second
	}
	if c.Transport.ResponseHeaderTimeout.Duration == 0 {
		c.Transport.ResponseHeaderTimeout.Duration = 10 * time.Second
	}
	if c.Transport.ExpectContinueTimeout.Duration == 0 {
		c.Transport.ExpectContinueTimeout.Duration = 1 * time.Second
	}
	if c.Transport.IdleConnTimeout.Duration == 0 {
		c.Transport.IdleConnTimeout.Duration = 90 * time.Second
	}
	if c.Transport.MaxIdleConns == 0 {
		c.Transport.MaxIdleConns = 1024
	}
	// Go's DefaultTransport uses MaxIdleConnsPerHost = 2, which causes severe
	// socket churn and TIME_WAIT exhaustion under proxy load.
	if c.Transport.MaxIdleConnsPerHost == 0 {
		c.Transport.MaxIdleConnsPerHost = 128
	}

	if c.Redis.Addr == "" {
		c.Redis.Addr = "127.0.0.1:6379"
	}
	if c.Redis.PoolSize <= 0 {
		c.Redis.PoolSize = 64
	}
	if c.Redis.MinIdleConns <= 0 {
		c.Redis.MinIdleConns = 8
	}
	if c.Redis.DialTimeout.Duration == 0 {
		c.Redis.DialTimeout.Duration = 2 * time.Second
	}
	if c.Redis.CommandTimeout.Duration == 0 {
		c.Redis.CommandTimeout.Duration = 100 * time.Millisecond
	}

	for i := range c.Routes {
		if c.Routes[i].Strategy == "" {
			c.Routes[i].Strategy = StrategyRoundRobin
		}
		for j := range c.Routes[i].Upstreams {
			if c.Routes[i].Upstreams[j].Weight <= 0 {
				c.Routes[i].Upstreams[j].Weight = 1
			}
		}

		hc := &c.Routes[i].HealthCheck
		if hc.Path == "" {
			hc.Path = "/health"
		}
		if hc.Interval.Duration == 0 {
			hc.Interval.Duration = 5 * time.Second
		}
		if hc.Timeout.Duration == 0 {
			hc.Timeout.Duration = 2 * time.Second
		}
		if hc.UnhealthyThreshold <= 0 {
			hc.UnhealthyThreshold = 3
		}
		if hc.HealthyThreshold <= 0 {
			hc.HealthyThreshold = 2
		}

		cb := &c.Routes[i].CircuitBreaker
		if cb.FailureThreshold <= 0 {
			cb.FailureThreshold = 5
		}
		if cb.SuccessThreshold <= 0 {
			cb.SuccessThreshold = 2
		}
		if cb.OpenTimeout.Duration == 0 {
			cb.OpenTimeout.Duration = 15 * time.Second
		}
		if cb.HalfOpenMaxRequests <= 0 {
			cb.HalfOpenMaxRequests = 1
		}

		rl := &c.Routes[i].RateLimit
		if rl.Algorithm == "" {
			rl.Algorithm = AlgorithmTokenBucket
		}
		if rl.KeyBy == "" {
			rl.KeyBy = KeyStrategyIP
		}
		if rl.KeyBy == KeyStrategyAPIKey && rl.HeaderName == "" {
			rl.HeaderName = "X-API-Key"
		}
		if rl.FailureMode == "" {
			rl.FailureMode = FailureModeFailOpen
		}
	}
}

// Validate verifies structural and semantic invariants before a config can go live.
func (c *Config) Validate() error {
	if c.Server.ReadHeaderTimeout.Duration <= 0 {
		return errors.New("server.read_header_timeout must be positive")
	}
	if c.Server.WriteTimeout.Duration > 0 && c.Transport.ResponseHeaderTimeout.Duration >= c.Server.WriteTimeout.Duration {
		return fmt.Errorf("transport.response_header_timeout (%s) must be less than server.write_timeout (%s)",
			c.Transport.ResponseHeaderTimeout.Duration, c.Server.WriteTimeout.Duration)
	}
	if c.Transport.MaxIdleConnsPerHost > c.Transport.MaxIdleConns {
		return fmt.Errorf("transport.max_idle_conns_per_host (%d) cannot exceed transport.max_idle_conns (%d)",
			c.Transport.MaxIdleConnsPerHost, c.Transport.MaxIdleConns)
	}
	if c.Redis.Enabled {
		if strings.TrimSpace(c.Redis.Addr) == "" {
			return errors.New("redis.addr cannot be empty when redis is enabled")
		}
		if c.Redis.CommandTimeout.Duration <= 0 {
			return errors.New("redis.command_timeout must be positive")
		}
	}
	if len(c.Routes) == 0 {
		return errors.New("at least one route must be configured")
	}

	seenIDs := make(map[string]struct{}, len(c.Routes))
	seenPrefixes := make(map[string]struct{}, len(c.Routes))

	for i, r := range c.Routes {
		if strings.TrimSpace(r.ID) == "" {
			return fmt.Errorf("routes[%d].id cannot be empty", i)
		}
		if _, dup := seenIDs[r.ID]; dup {
			return fmt.Errorf("duplicate route id %q", r.ID)
		}
		seenIDs[r.ID] = struct{}{}

		if !strings.HasPrefix(r.PathPrefix, "/") {
			return fmt.Errorf("route %q: path_prefix %q must start with '/'", r.ID, r.PathPrefix)
		}
		if _, dup := seenPrefixes[r.PathPrefix]; dup {
			return fmt.Errorf("duplicate route path_prefix %q", r.PathPrefix)
		}
		seenPrefixes[r.PathPrefix] = struct{}{}

		switch r.Strategy {
		case StrategyRoundRobin, StrategyLeastConnections:
		default:
			return fmt.Errorf("route %q: unsupported strategy %q", r.ID, r.Strategy)
		}

		if r.HealthCheck.Enabled {
			if !strings.HasPrefix(r.HealthCheck.Path, "/") {
				return fmt.Errorf("route %q: health_check.path %q must start with '/'", r.ID, r.HealthCheck.Path)
			}
			if r.HealthCheck.Interval.Duration <= 0 || r.HealthCheck.Timeout.Duration <= 0 {
				return fmt.Errorf("route %q: health_check interval and timeout must be positive", r.ID)
			}
			if r.HealthCheck.Timeout.Duration >= r.HealthCheck.Interval.Duration {
				return fmt.Errorf("route %q: health_check.timeout (%s) must be less than interval (%s)",
					r.ID, r.HealthCheck.Timeout.Duration, r.HealthCheck.Interval.Duration)
			}
		}

		if r.CircuitBreaker.Enabled {
			if r.CircuitBreaker.FailureThreshold <= 0 || r.CircuitBreaker.SuccessThreshold <= 0 {
				return fmt.Errorf("route %q: circuit_breaker thresholds must be positive", r.ID)
			}
			if r.CircuitBreaker.OpenTimeout.Duration <= 0 {
				return fmt.Errorf("route %q: circuit_breaker.open_timeout must be positive", r.ID)
			}
			if r.CircuitBreaker.HalfOpenMaxRequests <= 0 {
				return fmt.Errorf("route %q: circuit_breaker.half_open_max_requests must be positive", r.ID)
			}
		}

		if r.RateLimit.Enabled {
			if !c.Redis.Enabled && r.RateLimit.FailureMode != FailureModeLocalFallback {
				return fmt.Errorf("route %q: rate_limit requires redis.enabled=true (or failure_mode=%q)",
					r.ID, FailureModeLocalFallback)
			}
			switch r.RateLimit.KeyBy {
			case KeyStrategyIP, KeyStrategyAPIKey:
			case KeyStrategyHeader:
				if strings.TrimSpace(r.RateLimit.HeaderName) == "" {
					return fmt.Errorf("route %q: rate_limit.header_name is required when key_by=header", r.ID)
				}
			default:
				return fmt.Errorf("route %q: unsupported rate_limit.key_by %q", r.ID, r.RateLimit.KeyBy)
			}

			switch r.RateLimit.FailureMode {
			case FailureModeFailOpen, FailureModeFailClosed, FailureModeLocalFallback:
			default:
				return fmt.Errorf("route %q: unsupported rate_limit.failure_mode %q", r.ID, r.RateLimit.FailureMode)
			}

			switch r.RateLimit.Algorithm {
			case AlgorithmTokenBucket:
				if r.RateLimit.Capacity <= 0 || r.RateLimit.RefillRate <= 0 {
					return fmt.Errorf("route %q: token_bucket requires positive capacity and refill_rate", r.ID)
				}
			case AlgorithmSlidingWindow:
				if r.RateLimit.Limit <= 0 || r.RateLimit.Window.Duration <= 0 {
					return fmt.Errorf("route %q: sliding_window requires positive limit and window", r.ID)
				}
			default:
				return fmt.Errorf("route %q: unsupported rate_limit.algorithm %q", r.ID, r.RateLimit.Algorithm)
			}
		}

		if len(r.Upstreams) == 0 {
			return fmt.Errorf("route %q: at least one upstream is required", r.ID)
		}
		for j, u := range r.Upstreams {
			parsed, err := url.Parse(u.URL)
			if err != nil || parsed.Scheme == "" || parsed.Host == "" {
				return fmt.Errorf("route %q upstream[%d]: invalid url %q", r.ID, j, u.URL)
			}
			if parsed.Scheme != "http" && parsed.Scheme != "https" {
				return fmt.Errorf("route %q upstream[%d]: scheme must be http or https, got %q", r.ID, j, parsed.Scheme)
			}
		}
	}

	return nil
}
