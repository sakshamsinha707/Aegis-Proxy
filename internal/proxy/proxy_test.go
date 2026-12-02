package proxy

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"aegis-proxy/internal/config"
)

func TestProxyRewriteStripPrefixAndXForwardedSpoofProtection(t *testing.T) {
	var seenPath, seenXFF string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenPath = r.URL.Path
		seenXFF = r.Header.Get("X-Forwarded-For")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer upstream.Close()

	cfg := &config.Config{
		Transport: config.TransportConfig{
			DialTimeout:           config.Duration{Duration: time.Second},
			ResponseHeaderTimeout: config.Duration{Duration: 2 * time.Second},
			MaxIdleConns:          16,
			MaxIdleConnsPerHost:   8,
		},
		Routes: []config.RouteConfig{
			{
				ID:          "orders",
				PathPrefix:  "/api/v1/orders",
				StripPrefix: true,
				Strategy:    config.StrategyRoundRobin,
				Upstreams:   []config.UpstreamConfig{{URL: upstream.URL}},
			},
		},
	}

	h, err := NewHandler(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "http://proxy.local/api/v1/orders/42", nil)
	req.RemoteAddr = "203.0.113.10:54321"
	// Spoofed header from untrusted client must be stripped by ReverseProxy.Rewrite.
	req.Header.Set("X-Forwarded-For", "127.0.0.1")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if seenPath != "/42" {
		t.Fatalf("expected stripped path /42, got %q", seenPath)
	}
	if seenXFF != "203.0.113.10" {
		t.Fatalf("expected spoofed X-Forwarded-For stripped and replaced with client IP, got %q", seenXFF)
	}
}

func TestHotReloadDoesNotDropInFlightRequests(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})

	slowOldUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("old-ok"))
	}))
	defer slowOldUpstream.Close()

	newUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("new-ok"))
	}))
	defer newUpstream.Close()

	baseTransport := config.TransportConfig{
		DialTimeout:           config.Duration{Duration: time.Second},
		ResponseHeaderTimeout: config.Duration{Duration: 5 * time.Second},
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   8,
	}

	cfgOld := &config.Config{
		Transport: baseTransport,
		Routes: []config.RouteConfig{{
			ID:         "svc",
			PathPrefix: "/svc",
			Strategy:   config.StrategyRoundRobin,
			Upstreams:  []config.UpstreamConfig{{URL: slowOldUpstream.URL}},
		}},
	}
	cfgNew := &config.Config{
		Transport: baseTransport,
		Routes: []config.RouteConfig{{
			ID:         "svc",
			PathPrefix: "/svc",
			Strategy:   config.StrategyRoundRobin,
			Upstreams:  []config.UpstreamConfig{{URL: newUpstream.URL}},
		}},
	}

	h, err := NewHandler(cfgOld, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}

	proxySrv := httptest.NewServer(h)
	defer proxySrv.Close()

	client := &http.Client{Timeout: 5 * time.Second}

	oldDone := make(chan string, 1)
	go func() {
		resp, err := client.Get(proxySrv.URL + "/svc/slow")
		if err != nil {
			oldDone <- "err:" + err.Error()
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		oldDone <- string(b)
	}()

	<-started

	if err := h.Reload(cfgNew); err != nil {
		t.Fatalf("reload failed: %v", err)
	}

	respNew, err := client.Get(proxySrv.URL + "/svc/fast")
	if err != nil {
		t.Fatal(err)
	}
	bodyNew, _ := io.ReadAll(respNew.Body)
	respNew.Body.Close()
	if string(bodyNew) != "new-ok" {
		t.Fatalf("expected new-ok after reload, got %q", string(bodyNew))
	}

	close(release)
	if gotOld := <-oldDone; gotOld != "old-ok" {
		t.Fatalf("expected in-flight request to complete with old-ok, got %q", gotOld)
	}
}

func TestProxyCircuitBreakerFastFail503And4xxIgnored(t *testing.T) {
	var return500 atomic.Bool
	var upstreamHits atomic.Int32

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		if r.URL.Path == "/orders/not-found" {
			http.Error(w, "missing", http.StatusNotFound)
			return
		}
		if return500.Load() {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer upstream.Close()

	cfg := &config.Config{
		Transport: config.TransportConfig{
			DialTimeout:           config.Duration{Duration: time.Second},
			ResponseHeaderTimeout: config.Duration{Duration: 2 * time.Second},
			MaxIdleConns:          16,
			MaxIdleConnsPerHost:   8,
		},
		Routes: []config.RouteConfig{
			{
				ID:         "orders",
				PathPrefix: "/orders",
				Strategy:   config.StrategyRoundRobin,
				CircuitBreaker: config.CircuitBreakerConfig{
					Enabled:             true,
					FailureThreshold:    2,
					SuccessThreshold:    1,
					OpenTimeout:         config.Duration{Duration: 80 * time.Millisecond},
					HalfOpenMaxRequests: 1,
				},
				Upstreams: []config.UpstreamConfig{{URL: upstream.URL}},
			},
		},
	}

	h, err := NewHandler(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}

	// 4xx client errors must NOT trip the circuit breaker.
	for i := 0; i < 4; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orders/not-found", nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("expected 404, got %d", rec.Code)
		}
	}

	return500.Store(true)
	for i := 0; i < 2; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/orders/pay", nil))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", rec.Code)
		}
	}

	hitsBeforeOpen := upstreamHits.Load()

	recOpen := httptest.NewRecorder()
	h.ServeHTTP(recOpen, httptest.NewRequest(http.MethodGet, "/orders/pay", nil))
	if recOpen.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 fast-fail, got %d", recOpen.Code)
	}
	if recOpen.Header().Get("X-Aegis-Circuit") != "open" {
		t.Fatalf("expected X-Aegis-Circuit=open, got %q", recOpen.Header().Get("X-Aegis-Circuit"))
	}
	if upstreamHits.Load() != hitsBeforeOpen {
		t.Fatalf("upstream should not be called while circuit is open")
	}

	return500.Store(false)
	time.Sleep(100 * time.Millisecond)

	recRecovered := httptest.NewRecorder()
	h.ServeHTTP(recRecovered, httptest.NewRequest(http.MethodGet, "/orders/pay", nil))
	if recRecovered.Code != http.StatusOK {
		t.Fatalf("expected 200 after half-open recovery, got %d", recRecovered.Code)
	}

	mRec := httptest.NewRecorder()
	h.Metrics().Handler(h.UpstreamSamples).ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(mRec.Body.String(), `aegis_http_requests_total{route="orders",status="503"} 1`) {
		t.Fatalf("expected 503 counter in metrics:\n%s", mRec.Body.String())
	}
}

func TestProxyRateLimitHeadersAnd429(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer upstream.Close()

	cfg := &config.Config{
		Transport: config.TransportConfig{
			DialTimeout:           config.Duration{Duration: time.Second},
			ResponseHeaderTimeout: config.Duration{Duration: 2 * time.Second},
			MaxIdleConns:          16,
			MaxIdleConnsPerHost:   8,
		},
		Routes: []config.RouteConfig{
			{
				ID:         "limited",
				PathPrefix: "/limited",
				Strategy:   config.StrategyRoundRobin,
				RateLimit: config.RateLimitConfig{
					Enabled:     true,
					Algorithm:   config.AlgorithmTokenBucket,
					KeyBy:       config.KeyStrategyAPIKey,
					HeaderName:  "X-API-Key",
					FailureMode: config.FailureModeLocalFallback,
					Capacity:    2,
					RefillRate:  0.1,
				},
				Upstreams: []config.UpstreamConfig{{URL: upstream.URL}},
			},
		},
	}

	h, err := NewHandler(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer h.Stop()

	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/limited/data", nil)
		req.Header.Set("X-API-Key", "tenant-1")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("req %d expected 200, got %d", i, rec.Code)
		}
		if rec.Header().Get("X-RateLimit-Limit") != "2" {
			t.Fatalf("expected X-RateLimit-Limit=2, got %q", rec.Header().Get("X-RateLimit-Limit"))
		}
	}

	req3 := httptest.NewRequest(http.MethodGet, "/limited/data", nil)
	req3.Header.Set("X-API-Key", "tenant-1")
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429, got %d", rec3.Code)
	}
	if rec3.Header().Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("expected X-RateLimit-Remaining=0, got %q", rec3.Header().Get("X-RateLimit-Remaining"))
	}
	if rec3.Header().Get("Retry-After") == "" {
		t.Fatal("expected non-empty Retry-After header on 429")
	}

	reqOther := httptest.NewRequest(http.MethodGet, "/limited/data", nil)
	reqOther.Header.Set("X-API-Key", "tenant-2")
	recOther := httptest.NewRecorder()
	h.ServeHTTP(recOther, reqOther)
	if recOther.Code != http.StatusOK {
		t.Fatalf("expected tenant-2 to be allowed (200), got %d", recOther.Code)
	}

	mRec := httptest.NewRecorder()
	h.Metrics().Handler(h.UpstreamSamples).ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if mRec.Code != http.StatusOK {
		t.Fatalf("expected 200 from metrics handler, got %d", mRec.Code)
	}
	metricsBody := mRec.Body.String()
	if !strings.Contains(metricsBody, `aegis_http_requests_total{route="limited",status="429"} 1`) {
		t.Fatalf("expected 429 counter in metrics:\n%s", metricsBody)
	}
}
