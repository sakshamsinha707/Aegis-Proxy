package ratelimit

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestRedisLuaIntegration verifies Token Bucket and Sliding Window atomicity
// across two simulated proxy instances sharing a single Redis backend.
// Run with: AEGIS_REDIS_ADDR=127.0.0.1:6379 go test -race -v ./internal/ratelimit/...
func TestRedisLuaIntegration(t *testing.T) {
	addr := os.Getenv("AEGIS_REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:        addr,
		DialTimeout: time.Second,
	})
	defer rdb.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("skipping Redis integration test (%s unreachable): %v", addr, err)
	}

	if err := WarmupScripts(ctx, rdb); err != nil {
		t.Fatalf("WarmupScripts failed: %v", err)
	}

	t.Run("token_bucket_cross_instance_concurrency", func(t *testing.T) {
		key := "aegis:test:tb:" + time.Now().Format("150405.000000")
		defer rdb.Del(context.Background(), key)

		proxyA := NewRedisTokenBucket(rdb, 10, 0.001, 200*time.Millisecond)
		proxyB := NewRedisTokenBucket(rdb, 10, 0.001, 200*time.Millisecond)

		var allowed atomic.Int32
		var wg sync.WaitGroup
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				lim := proxyA
				if idx%2 == 1 {
					lim = proxyB
				}
				d, err := lim.Allow(context.Background(), key)
				if err != nil {
					t.Errorf("Allow failed: %v", err)
					return
				}
				if d.Allowed {
					allowed.Add(1)
				}
			}(i)
		}
		wg.Wait()

		if got := allowed.Load(); got != 10 {
			t.Fatalf("expected exactly 10 concurrent requests admitted across 2 instances, got %d", got)
		}
	})

	t.Run("sliding_window_cross_instance_concurrency", func(t *testing.T) {
		key := "aegis:test:sw:" + time.Now().Format("150405.000000")
		defer rdb.Del(context.Background(), key)

		proxyA := NewRedisSlidingWindow(rdb, 5, 2*time.Second, 200*time.Millisecond)
		proxyB := NewRedisSlidingWindow(rdb, 5, 2*time.Second, 200*time.Millisecond)

		var allowed atomic.Int32
		var wg sync.WaitGroup
		for i := 0; i < 12; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				lim := proxyA
				if idx%2 == 1 {
					lim = proxyB
				}
				d, err := lim.Allow(context.Background(), key)
				if err != nil {
					t.Errorf("Allow failed: %v", err)
					return
				}
				if d.Allowed {
					allowed.Add(1)
				}
			}(i)
		}
		wg.Wait()

		if got := allowed.Load(); got != 5 {
			t.Fatalf("expected exactly 5 concurrent requests admitted across 2 instances, got %d", got)
		}
	})
}
