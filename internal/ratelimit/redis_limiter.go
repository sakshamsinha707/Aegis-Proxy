package ratelimit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisTokenBucket enforces a distributed token bucket via atomic Redis Lua.
type RedisTokenBucket struct {
	client     redis.Scripter
	capacity   int
	refillRate float64
	cmdTimeout time.Duration
}

// NewRedisTokenBucket constructs a distributed token-bucket limiter.
func NewRedisTokenBucket(
	client redis.Scripter,
	capacity int,
	refillRate float64,
	cmdTimeout time.Duration,
) *RedisTokenBucket {
	if cmdTimeout <= 0 {
		cmdTimeout = 100 * time.Millisecond
	}
	return &RedisTokenBucket{
		client:     client,
		capacity:   capacity,
		refillRate: refillRate,
		cmdTimeout: cmdTimeout,
	}
}

// Allow consumes 1 token for key if available.
func (l *RedisTokenBucket) Allow(ctx context.Context, key string) (Decision, error) {
	callCtx, cancel := context.WithTimeout(ctx, l.cmdTimeout)
	defer cancel()

	res, err := tokenBucketScript.Run(
		callCtx,
		l.client,
		[]string{key},
		l.capacity,
		l.refillRate,
		1,
	).Slice()
	if err != nil {
		return Decision{}, fmt.Errorf("redis token_bucket eval: %w", err)
	}

	return parseLuaDecision(res, l.capacity)
}

// RedisSlidingWindow enforces an exact distributed sliding window log via Redis ZSET + Lua.
type RedisSlidingWindow struct {
	client     redis.Scripter
	limit      int
	window     time.Duration
	cmdTimeout time.Duration
	instanceID string
	seq        atomic.Uint64
}

// NewRedisSlidingWindow constructs a distributed sliding-window limiter.
func NewRedisSlidingWindow(
	client redis.Scripter,
	limit int,
	window time.Duration,
	cmdTimeout time.Duration,
) *RedisSlidingWindow {
	if cmdTimeout <= 0 {
		cmdTimeout = 100 * time.Millisecond
	}
	return &RedisSlidingWindow{
		client:     client,
		limit:      limit,
		window:     window,
		cmdTimeout: cmdTimeout,
		instanceID: randomInstanceTag(),
	}
}

// Allow records and checks whether key is within the sliding window limit.
func (l *RedisSlidingWindow) Allow(ctx context.Context, key string) (Decision, error) {
	callCtx, cancel := context.WithTimeout(ctx, l.cmdTimeout)
	defer cancel()

	member := l.instanceID + ":" +
		strconv.FormatInt(time.Now().UnixNano(), 36) + ":" +
		strconv.FormatUint(l.seq.Add(1), 36)

	res, err := slidingWindowScript.Run(
		callCtx,
		l.client,
		[]string{key},
		l.limit,
		l.window.Milliseconds(),
		member,
	).Slice()
	if err != nil {
		return Decision{}, fmt.Errorf("redis sliding_window eval: %w", err)
	}

	return parseLuaDecision(res, l.limit)
}

func parseLuaDecision(res []any, limit int) (Decision, error) {
	if len(res) < 3 {
		return Decision{}, fmt.Errorf("unexpected lua script response length: %d", len(res))
	}
	allowedInt, err := toInt64(res[0])
	if err != nil {
		return Decision{}, fmt.Errorf("invalid allowed value: %w", err)
	}
	remainingInt, err := toInt64(res[1])
	if err != nil {
		return Decision{}, fmt.Errorf("invalid remaining value: %w", err)
	}
	retryMS, err := toInt64(res[2])
	if err != nil {
		return Decision{}, fmt.Errorf("invalid retry_after_ms value: %w", err)
	}

	return Decision{
		Allowed:    allowedInt == 1,
		Limit:      limit,
		Remaining:  int(remainingInt),
		RetryAfter: time.Duration(retryMS) * time.Millisecond,
		Source:     "redis",
	}, nil
}

func toInt64(v any) (int64, error) {
	switch n := v.(type) {
	case int64:
		return n, nil
	case int:
		return int64(n), nil
	case string:
		return strconv.ParseInt(n, 10, 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to int64", v)
	}
}

func randomInstanceTag() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return hex.EncodeToString(b[:])
}
