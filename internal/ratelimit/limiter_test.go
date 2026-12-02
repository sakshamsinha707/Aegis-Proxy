package ratelimit

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"aegis-proxy/internal/config"
)

type stubLimiter struct {
	decision Decision
	err      error
}

func (s *stubLimiter) Allow(_ context.Context, _ string) (Decision, error) {
	return s.decision, s.err
}

func TestLocalTokenBucketBurstRefillAndConcurrency(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tb := NewLocalTokenBucket(3, 2.0, func() time.Time { return now })

	for i := 0; i < 3; i++ {
		d, err := tb.Allow(context.Background(), "client-1")
		if err != nil || !d.Allowed {
			t.Fatalf("request %d expected allowed, got allowed=%v err=%v", i, d.Allowed, err)
		}
		if d.Remaining != 2-i {
			t.Fatalf("request %d remaining=%d, want %d", i, d.Remaining, 2-i)
		}
	}

	denied, err := tb.Allow(context.Background(), "client-1")
	if err != nil {
		t.Fatal(err)
	}
	if denied.Allowed {
		t.Fatal("expected 4th request to be denied")
	}
	if denied.RetryAfter < 450*time.Millisecond || denied.RetryAfter > 550*time.Millisecond {
		t.Fatalf("expected ~500ms retry_after, got %v", denied.RetryAfter)
	}

	now = now.Add(500 * time.Millisecond)
	d, _ := tb.Allow(context.Background(), "client-1")
	if !d.Allowed {
		t.Fatal("expected request allowed after 500ms refill")
	}

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				_, _ = tb.Allow(context.Background(), "concurrent-key")
			}
		}(g)
	}
	wg.Wait()
}

func TestLocalSlidingWindowExactExpiry(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	sw := NewLocalSlidingWindow(2, time.Second, func() time.Time { return now })

	d1, _ := sw.Allow(context.Background(), "k")
	now = now.Add(400 * time.Millisecond)
	d2, _ := sw.Allow(context.Background(), "k")
	if !d1.Allowed || !d2.Allowed || d2.Remaining != 0 {
		t.Fatalf("expected first two requests allowed; d1=%+v d2=%+v", d1, d2)
	}

	now = now.Add(200 * time.Millisecond)
	d3, _ := sw.Allow(context.Background(), "k")
	if d3.Allowed {
		t.Fatal("expected 3rd request within 1s window to be denied")
	}
	if d3.RetryAfter != 400*time.Millisecond {
		t.Fatalf("expected 400ms retry_after, got %v", d3.RetryAfter)
	}

	now = now.Add(401 * time.Millisecond)
	d4, _ := sw.Allow(context.Background(), "k")
	if !d4.Allowed {
		t.Fatalf("expected request allowed after oldest slid out, got %+v", d4)
	}
}

func TestResilientLimiterFailureModes(t *testing.T) {
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))
	redisDown := &stubLimiter{err: errors.New("connection refused")}

	t.Run("fail_open", func(t *testing.T) {
		rl := NewResilientLimiter("r1", 10, redisDown, nil, config.FailureModeFailOpen, discardLog)
		d, err := rl.Allow(context.Background(), "k")
		if err != nil || !d.Allowed || d.Source != "fail-open" {
			t.Fatalf("expected fail-open allow, got d=%+v err=%v", d, err)
		}
	})

	t.Run("fail_closed", func(t *testing.T) {
		rl := NewResilientLimiter("r1", 10, redisDown, nil, config.FailureModeFailClosed, discardLog)
		_, err := rl.Allow(context.Background(), "k")
		if !errors.Is(err, ErrLimiterUnavailable) {
			t.Fatalf("expected ErrLimiterUnavailable, got %v", err)
		}
	})

	t.Run("local_fallback", func(t *testing.T) {
		local := NewLocalTokenBucket(1, 0.1, nil)
		rl := NewResilientLimiter("r1", 1, redisDown, local, config.FailureModeLocalFallback, discardLog)
		d1, err := rl.Allow(context.Background(), "k")
		if err != nil || !d1.Allowed || d1.Source != "local-fallback" {
			t.Fatalf("expected first fallback allow, got d=%+v err=%v", d1, err)
		}
		d2, err := rl.Allow(context.Background(), "k")
		if err != nil || d2.Allowed {
			t.Fatalf("expected second fallback request denied, got d=%+v err=%v", d2, err)
		}
	})
}

func TestExtractIdentity(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/api/v1/orders", nil)
	req.RemoteAddr = "198.51.100.7:12345"
	req.Header.Set("X-Forwarded-For", "1.2.3.4")

	// Untrusted X-Forwarded-For must be ignored by default.
	gotIP := ExtractIdentity(req, config.RateLimitConfig{KeyBy: config.KeyStrategyIP})
	if gotIP != "ip:198.51.100.7" {
		t.Fatalf("expected ip:198.51.100.7, got %q", gotIP)
	}

	// API key strategy extracts header when present, falls back to IP when absent.
	gotFallback := ExtractIdentity(req, config.RateLimitConfig{KeyBy: config.KeyStrategyAPIKey, HeaderName: "X-API-Key"})
	if gotFallback != "ip:198.51.100.7" {
		t.Fatalf("expected fallback to IP when X-API-Key missing, got %q", gotFallback)
	}

	req.Header.Set("X-API-Key", "tenant-abc")
	gotKey := ExtractIdentity(req, config.RateLimitConfig{KeyBy: config.KeyStrategyAPIKey, HeaderName: "X-API-Key"})
	if gotKey != "key:tenant-abc" {
		t.Fatalf("expected key:tenant-abc, got %q", gotKey)
	}
}
