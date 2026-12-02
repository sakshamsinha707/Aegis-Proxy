package proxy

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"aegis-proxy/internal/config"
)

func TestActiveHealthCheckEvictsAndRecoversTarget(t *testing.T) {
	var failHealth atomic.Bool

	upstream1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			if failHealth.Load() {
				http.Error(w, "unhealthy", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("u1"))
	}))
	defer upstream1.Close()

	upstream2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("u2"))
	}))
	defer upstream2.Close()

	cfg := &config.Config{
		Transport: config.TransportConfig{
			DialTimeout:           config.Duration{Duration: time.Second},
			ResponseHeaderTimeout: config.Duration{Duration: 2 * time.Second},
			MaxIdleConns:          16,
			MaxIdleConnsPerHost:   8,
		},
		Routes: []config.RouteConfig{
			{
				ID:         "svc",
				PathPrefix: "/svc",
				Strategy:   config.StrategyRoundRobin,
				HealthCheck: config.HealthCheckConfig{
					Enabled:            true,
					Path:               "/health",
					Interval:           config.Duration{Duration: 25 * time.Millisecond},
					Timeout:            config.Duration{Duration: 20 * time.Millisecond},
					UnhealthyThreshold: 2,
					HealthyThreshold:   2,
				},
				Upstreams: []config.UpstreamConfig{
					{URL: upstream1.URL},
					{URL: upstream2.URL},
				},
			},
		},
	}

	h, err := NewHandler(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h.Start(ctx)
	defer h.Stop()

	targets := h.CurrentSnapshot().Router.Routes()[0].Targets

	failHealth.Store(true)
	waitUntil(t, 2*time.Second, func() bool {
		return !targets[0].IsHealthy() && targets[1].IsHealthy()
	})

	for i := 0; i < 4; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/svc/test", nil))
		if rec.Code != http.StatusOK || rec.Body.String() != "u2" {
			t.Fatalf("expected 200 u2, got %d %q", rec.Code, rec.Body.String())
		}
	}

	failHealth.Store(false)
	waitUntil(t, 2*time.Second, func() bool {
		return targets[0].IsHealthy()
	})
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not satisfied within %s", timeout)
}
