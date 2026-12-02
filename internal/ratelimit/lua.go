package ratelimit

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// tokenBucketLua implements an atomic Token Bucket using Redis server-side TIME.
//
// KEYS[1]: bucket hash key
// ARGV[1]: capacity (max burst tokens)
// ARGV[2]: refill_rate (tokens per second)
// ARGV[3]: requested tokens (typically 1)
//
// Returns: { allowed (0|1), remaining_tokens (int), retry_after_ms (int) }
const tokenBucketLua = `
if redis.replicate_commands then
	redis.replicate_commands()
end

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])

local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)

local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local last_ts = tonumber(data[2])

if tokens == nil or last_ts == nil then
	tokens = capacity
	last_ts = now_ms
else
	local elapsed_ms = math.max(0, now_ms - last_ts)
	local added = (elapsed_ms / 1000.0) * rate
	tokens = math.min(capacity, tokens + added)
	last_ts = now_ms
end

local allowed = 0
local retry_after_ms = 0
if tokens >= requested then
	tokens = tokens - requested
	allowed = 1
else
	local deficit = requested - tokens
	if rate > 0 then
		retry_after_ms = math.ceil((deficit / rate) * 1000.0)
	else
		retry_after_ms = 1000
	end
end

local ttl_sec = 60
if rate > 0 then
	ttl_sec = math.max(1, math.ceil((capacity / rate) * 2))
end

redis.call('HMSET', key, 'tokens', string.format('%.6f', tokens), 'ts', tostring(last_ts))
redis.call('EXPIRE', key, ttl_sec)

local remaining = math.max(0, math.floor(tokens))
return { allowed, remaining, retry_after_ms }
`

// slidingWindowLua implements an atomic Sliding Window Log using a Redis ZSET
// and server-side TIME so all proxy nodes share a single authoritative clock.
//
// KEYS[1]: sorted-set key
// ARGV[1]: limit (max requests allowed per window)
// ARGV[2]: window_ms (window duration in milliseconds)
// ARGV[3]: unique_member (unique per-request member ID across all proxy instances)
//
// Returns: { allowed (0|1), remaining (int), retry_after_ms (int) }
const slidingWindowLua = `
if redis.replicate_commands then
	redis.replicate_commands()
end

local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local member = ARGV[3]

local now = redis.call('TIME')
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
local window_start = now_ms - window_ms

redis.call('ZREMRANGEBYSCORE', key, '-inf', window_start)
local count = redis.call('ZCARD', key)

if count < limit then
	redis.call('ZADD', key, now_ms, member)
	redis.call('PEXPIRE', key, window_ms)
	return { 1, limit - count - 1, 0 }
end

local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
local retry_after_ms = window_ms
if #oldest >= 2 then
	local oldest_ts = tonumber(oldest[2])
	retry_after_ms = math.max(1, (oldest_ts + window_ms) - now_ms)
end

redis.call('PEXPIRE', key, window_ms)
return { 0, 0, retry_after_ms }
`

var (
	tokenBucketScript   = redis.NewScript(tokenBucketLua)
	slidingWindowScript = redis.NewScript(slidingWindowLua)
)

// WarmupScripts preloads both Lua scripts into Redis via SCRIPT LOAD so
// steady-state traffic uses EVALSHA without transmitting script bodies.
// If Redis later restarts or flushes its script cache, go-redis's Script.Run
// automatically handles NOSCRIPT by falling back to EVAL.
func WarmupScripts(ctx context.Context, client redis.Scripter) error {
	if _, err := tokenBucketScript.Load(ctx, client).Result(); err != nil {
		return fmt.Errorf("load token_bucket lua script: %w", err)
	}
	if _, err := slidingWindowScript.Load(ctx, client).Result(); err != nil {
		return fmt.Errorf("load sliding_window lua script: %w", err)
	}
	return nil
}
