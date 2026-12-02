package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"
)

const defaultMaxLocalEntries = 10000

type localBucketEntry struct {
	tokens   float64
	lastTS   time.Time
	lastSeen time.Time
}

// LocalTokenBucket is an in-memory fallback token-bucket limiter with bounded
// capacity to prevent unbounded memory growth under high-cardinality keys.
type LocalTokenBucket struct {
	capacity   int
	refillRate float64
	maxEntries int
	now        func() time.Time

	mu      sync.Mutex
	entries map[string]*localBucketEntry
}

// NewLocalTokenBucket constructs a thread-safe in-memory token bucket limiter.
func NewLocalTokenBucket(capacity int, refillRate float64, now func() time.Time) *LocalTokenBucket {
	if now == nil {
		now = time.Now
	}
	return &LocalTokenBucket{
		capacity:   capacity,
		refillRate: refillRate,
		maxEntries: defaultMaxLocalEntries,
		now:        now,
		entries:    make(map[string]*localBucketEntry),
	}
}

// Allow evaluates and updates the local token bucket for key.
func (l *LocalTokenBucket) Allow(_ context.Context, key string) (Decision, error) {
	now := l.now()

	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.entries) >= l.maxEntries {
		l.evictStaleLocked(now)
	}

	entry, ok := l.entries[key]
	if !ok {
		entry = &localBucketEntry{
			tokens:   float64(l.capacity),
			lastTS:   now,
			lastSeen: now,
		}
		l.entries[key] = entry
	} else {
		elapsed := now.Sub(entry.lastTS).Seconds()
		if elapsed > 0 {
			entry.tokens = math.Min(float64(l.capacity), entry.tokens+elapsed*l.refillRate)
			entry.lastTS = now
		}
		entry.lastSeen = now
	}

	if entry.tokens >= 1.0 {
		entry.tokens -= 1.0
		return Decision{
			Allowed:   true,
			Limit:     l.capacity,
			Remaining: int(math.Floor(entry.tokens)),
			Source:    "local-fallback",
		}, nil
	}

	retryAfter := time.Second
	if l.refillRate > 0 {
		deficit := 1.0 - entry.tokens
		retryAfter = time.Duration(math.Ceil((deficit / l.refillRate) * float64(time.Second)))
		if retryAfter < time.Millisecond {
			retryAfter = time.Millisecond
		}
	}

	return Decision{
		Allowed:    false,
		Limit:      l.capacity,
		Remaining:  0,
		RetryAfter: retryAfter,
		Source:     "local-fallback",
	}, nil
}

func (l *LocalTokenBucket) evictStaleLocked(now time.Time) {
	idleCutoff := 60 * time.Second
	if l.refillRate > 0 {
		refillWindow := time.Duration(float64(l.capacity)/l.refillRate*2) * time.Second
		if refillWindow > idleCutoff {
			idleCutoff = refillWindow
		}
	}
	for k, e := range l.entries {
		if now.Sub(e.lastSeen) > idleCutoff {
			delete(l.entries, k)
		}
	}
	// Enforce maxEntries cap when all keys are actively churning.
	for k := range l.entries {
		if len(l.entries) < l.maxEntries {
			break
		}
		delete(l.entries, k)
	}
}

// LocalSlidingWindow is an in-memory fallback sliding-window limiter.
type LocalSlidingWindow struct {
	limit      int
	window     time.Duration
	maxEntries int
	now        func() time.Time

	mu      sync.Mutex
	entries map[string][]time.Time
}

// NewLocalSlidingWindow constructs a thread-safe in-memory sliding-window limiter.
func NewLocalSlidingWindow(limit int, window time.Duration, now func() time.Time) *LocalSlidingWindow {
	if now == nil {
		now = time.Now
	}
	return &LocalSlidingWindow{
		limit:      limit,
		window:     window,
		maxEntries: defaultMaxLocalEntries,
		now:        now,
		entries:    make(map[string][]time.Time),
	}
}

// Allow evaluates and updates the local sliding window log for key.
func (l *LocalSlidingWindow) Allow(_ context.Context, key string) (Decision, error) {
	now := l.now()
	cutoff := now.Add(-l.window)

	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.entries) >= l.maxEntries {
		l.evictExpiredLocked(cutoff)
	}

	timestamps := l.entries[key]
	// Prune timestamps outside the active window (timestamps are appended monotonically).
	idx := 0
	for idx < len(timestamps) && !timestamps[idx].After(cutoff) {
		idx++
	}
	if idx > 0 {
		timestamps = timestamps[idx:]
	}

	if len(timestamps) < l.limit {
		timestamps = append(timestamps, now)
		l.entries[key] = timestamps
		return Decision{
			Allowed:   true,
			Limit:     l.limit,
			Remaining: l.limit - len(timestamps),
			Source:    "local-fallback",
		}, nil
	}

	l.entries[key] = timestamps
	retryAfter := timestamps[0].Add(l.window).Sub(now)
	if retryAfter < time.Millisecond {
		retryAfter = time.Millisecond
	}

	return Decision{
		Allowed:    false,
		Limit:      l.limit,
		Remaining:  0,
		RetryAfter: retryAfter,
		Source:     "local-fallback",
	}, nil
}

func (l *LocalSlidingWindow) evictExpiredLocked(cutoff time.Time) {
	for k, ts := range l.entries {
		if len(ts) == 0 || !ts[len(ts)-1].After(cutoff) {
			delete(l.entries, k)
		}
	}
	for k := range l.entries {
		if len(l.entries) < l.maxEntries {
			break
		}
		delete(l.entries, k)
	}
}
