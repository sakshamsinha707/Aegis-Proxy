package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPrometheusExpositionAndConcurrency(t *testing.T) {
	reg := NewRegistry()
	reg.ObserveRequest("orders-v1", http.StatusOK, 15*time.Millisecond)
	reg.ObserveRequest("orders-v1", http.StatusTooManyRequests, 2*time.Millisecond)
	reg.ObserveRateLimit("orders-v1", "allowed", "redis")
	reg.ObserveRateLimit("orders-v1", "denied", "redis")
	reg.ObserveBreakerTrip("orders-v1/upstream-1:9001", "open")

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				reg.ObserveRequest("users-v1", http.StatusOK, 5*time.Millisecond)
			}
		}()
	}
	wg.Wait()

	h := reg.Handler(func() []UpstreamSample {
		return []UpstreamSample{
			{RouteID: "orders-v1", Upstream: "upstream-1:9001", Healthy: true, ActiveConns: 3},
		}
	})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	body := rec.Body.String()
	expected := []string{
		`aegis_http_requests_total{route="orders-v1",status="200"} 1`,
		`aegis_http_requests_total{route="orders-v1",status="429"} 1`,
		`aegis_http_requests_total{route="users-v1",status="200"} 800`,
		`aegis_http_request_duration_seconds_count{route="orders-v1"} 2`,
		`aegis_rate_limit_decisions_total{route="orders-v1",outcome="denied",source="redis"} 1`,
		`aegis_circuit_breaker_transitions_total{breaker="orders-v1/upstream-1:9001",to_state="open"} 1`,
		`aegis_upstream_healthy{route="orders-v1",upstream="upstream-1:9001"} 1`,
		`aegis_upstream_active_connections{route="orders-v1",upstream="upstream-1:9001"} 3`,
	}
	for _, want := range expected {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
}
