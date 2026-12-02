# Aegis Proxy — L7 Reverse Proxy & Distributed Rate Limiter

A production-grade Layer-7 Reverse Proxy and Redis-backed Distributed Rate Limiter built in idiomatic Go (`net/http`, `httputil.ReverseProxy`, `go-redis/v9`).

---

## Architecture Overview

```text
Client ──▶ http.Server (ReadHeaderTimeout, ReadTimeout, WriteTimeout, IdleTimeout)
              │
              ▼
       atomic.Pointer[Snapshot]  ◀── Zero-downtime SHA-256 config hot-reload
              │                      (updates routes, pools, & dynamic reload_interval)
              ├─▶ Longest-Prefix Router (segment-boundary safe)
              │
              ├─▶ Distributed Rate Limiter (Redis Lua: Token Bucket / Sliding Window)
              │       ├─ redis.call('TIME') + SCRIPT LOAD / EVALSHA (NOSCRIPT fallback)
              │       └─ Outage policy: fail_open | fail_closed | local_fallback
              │
              ├─▶ Load Balancer (CAS Round-Robin / Least-Connections, lock-free atomics)
              │       └─ Skips targets evicted by Active Health Checks (/health)
              │
              ├─▶ Per-Upstream Circuit Breaker (Closed ──▶ Open ──▶ Half-Open)
              │       └─ Fast-fails with 503 + X-Aegis-Circuit: open + generation tickets
              │
              ▼
       httputil.ReverseProxy.Rewrite (strips spoofed X-Forwarded-*, tuned Transport pool)
              │
              ▼
       Upstream Services

Isolated Admin Listener (:9100):  /healthz  |  /metrics (Prometheus)  |  /debug/pprof/ (guarded)
```

## Project Layout

- `cmd/proxy/main.go` — Proxy entrypoint, isolated admin server (`/metrics`, `/healthz`, guarded `/debug/pprof/*`), SHA-256 config watcher with dynamic `reload_interval`, and graceful shutdown.
- `cmd/mock-upstream/main.go` — Mock backend service (`/health`, `/fail`, JSON header echo).
- `internal/config/` — JSON schema, human-readable `Duration` parsing, defaults, and strict invariant validation.
- `internal/proxy/` — `Handler`, atomic `Snapshot` hot-reload, longest-prefix `Router`, CAS `RoundRobinBalancer` & lock-free `LeastConnectionsBalancer`, and active `health.go` prober.
- `internal/breaker/` — Thread-safe `CircuitBreaker` (`Closed -> Open -> Half-Open`) with generation `Ticket`s to reject stale late responses.
- `internal/ratelimit/` — Redis Lua `TokenBucket` & `SlidingWindow`, `WarmupScripts` (`SCRIPT LOAD`), bounded-memory local fallback limiters, `ResilientLimiter`, and spoof-safe identity extractor.
- `internal/metrics/` — Zero-dependency Prometheus `0.0.4` text-format counters, gauges, and latency histograms (recording `429`, `503`, and proxied responses uniformly).
- `configs/` — `config.json` (local) and `config.docker.json` (multi-node Docker Compose).
- `Dockerfile`, `.dockerignore`, `docker-compose.yml` — Multi-stage `golang:1.25-alpine` build and local 2-proxy + Redis + 3-upstream stack.

---

## Key Design Choices (SDE Interview Reference)

| Concern | Implementation | Why It Matters |
| :--- | :--- | :--- |
| Zero-downtime hot reload | `atomic.Pointer[Snapshot]` + `prev.Transport.CloseIdleConnections()` | Lock-free reads on the hot path; in-flight requests finish on the old snapshot while only idle keep-alive sockets close. |
| Header spoofing defense | `httputil.ReverseProxy.Rewrite` + `pr.SetXForwarded()` | `Rewrite` strips untrusted inbound `X-Forwarded-*` headers before setting real peer metadata (unlike legacy `Director`). |
| Connection pool tuning | `MaxIdleConnsPerHost: 128`, `ResponseHeaderTimeout < WriteTimeout` | Avoids Go's default `MaxIdleConnsPerHost = 2` socket churn (`TIME_WAIT` exhaustion) and bounds hung upstreams. |
| Skew-free Round-Robin | Lock-free `CompareAndSwap` cursor advance (`cur + offset + 1`) | Prevents the healthy neighbor immediately after an unhealthy node from receiving double traffic. |
| Stale breaker outcomes | Monotonic `Ticket.generation` in `breaker.CircuitBreaker` | Prevents slow pre-outage requests from corrupting counters or re-tripping a recovered `Closed` generation. |
| Distributed rate limits | Redis Lua (`EVALSHA` + `redis.call('TIME')`) | Eliminates check-then-act races and cross-node clock drift; `NOSCRIPT` falls back transparently on Redis restart. |
| Safe observability | Separate `:9100` admin server + `statusResponseWriter.Unwrap()` | Keeps `/debug/pprof/*` off the public port (with optional Bearer auth) while preserving `Flusher`/deadlines. |

---

## Running Tests

### Option A: Local Go Toolchain (Go 1.22+)

1. **Unit tests with race detector:**
   ```bash
   go test -race -v ./...
   ```

2. **Unit + Redis integration tests (against local/Docker Redis):**
   ```bash
   docker compose up -d redis
   AEGIS_REDIS_ADDR=127.0.0.1:6379 go test -race -v ./...
   ```

### Option B: Run `-race` & Redis Integration Tests via Docker (No Local Go Required)

```powershell
docker network create aegis-test-net
docker run -d --name aegis-test-redis --network aegis-test-net redis:7-alpine
docker run --rm --network aegis-test-net -v "${PWD}:/src" -w /src -e AEGIS_REDIS_ADDR=aegis-test-redis:6379 golang:1.25 go test -race -v ./...
docker rm -f aegis-test-redis
docker network rm aegis-test-net
```

---

## Local Multi-Node Cluster (Docker Compose)

Spin up Redis 7, 3 mock upstreams (`upstream-1..3`), and 2 proxy nodes (`proxy-1` on `:8081`, `proxy-2` on `:8082` with admin ports `:9101` and `:9102`):
```bash
docker compose up --build -d
```

### 1. Verify Cross-Instance Distributed Rate Limiting
`orders-v1` uses a Redis Token Bucket (`capacity: 20`, `refill_rate: 10/s`) keyed by `X-API-Key`. Alternating requests between `proxy-1` (`:8081`) and `proxy-2` (`:8082`) share the same Redis bucket:

**Bash:**
```bash
for i in $(seq 1 25); do
  port=$((8081 + (i % 2)))
  code=$(curl -s -o /dev/null -w "%{http_code}" -H "X-API-Key: demo-tenant" "http://127.0.0.1:${port}/api/v1/orders/items")
  echo "req=$i port=$port status=$code"
done
```

**PowerShell:**
```powershell
1..25 | ForEach-Object {
  $port = 8081 + ($_ % 2)
  $code = curl.exe -s -o NUL -w "%{http_code}" -H "X-API-Key: demo-tenant" "http://127.0.0.1:$port/api/v1/orders/items"
  Write-Host "req=$_ port=$port status=$code"
}
```
The first 20 burst requests return `200`, followed by `429` with `Retry-After`, `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and `X-Aegis-RateLimit-Source: redis`.

### 2. Verify Circuit Breaker Fast-Fail (`503`)
`orders-v1` balances across 2 upstreams, each with `failure_threshold: 5`. Sending 12 requests to `/api/v1/orders/fail` trips both upstreams `Open` and triggers immediate `503` fast-fails with `X-Aegis-Circuit: open`:
```bash
for i in $(seq 1 12); do
  curl -i -s -H "X-API-Key: breaker-test" "http://127.0.0.1:8081/api/v1/orders/fail" | head -n 8
done
```

### 3. Verify Zero-Downtime Config Hot-Reload
Edit `configs/config.docker.json` (such as changing `capacity`, `strategy`, or `server.reload_interval`) while traffic is flowing. Within the active `reload_interval` (`2s` by default), both `proxy-1` and `proxy-2` atomically swap routing snapshots and dynamically reset the watcher ticker without dropping active connections.

### 4. Inspect Prometheus Metrics & Guarded `pprof`
- **Prometheus `/metrics`:**
  ```bash
  curl -s http://127.0.0.1:9101/metrics
  ```
  Exposes `aegis_http_requests_total` (including `429` and `503`), `aegis_http_request_duration_seconds_*`, `aegis_rate_limit_decisions_total`, `aegis_circuit_breaker_transitions_total`, `aegis_upstream_healthy`, and `aegis_upstream_active_connections`.
- **CPU / Heap profiling via `pprof`** (enabled on admin ports `9101`/`9102` in `config.docker.json`, disabled by default in `config.json`):
  ```bash
  go tool pprof -http=:6060 http://127.0.0.1:9101/debug/pprof/heap
  go tool pprof -http=:6060 "http://127.0.0.1:9101/debug/pprof/profile?seconds=15"
  ```

---

## Benchmarking Guide

Use `hey` or `wrk` to measure proxy throughput, tail latency (`p50`/`p95`/`p99`), and Redis rate-limit overhead against the multi-node cluster.

1. **Baseline Proxy + Redis Rate Limit Throughput (100 concurrent connections, 15s):**
   ```bash
   hey -z 15s -c 100 -H "X-API-Key: bench" http://127.0.0.1:8081/api/v1/orders/ping
   ```
   *(With `capacity: 20` and `refill_rate: 10`, expect 20 burst `200` responses plus ~10 req/s thereafter, with remaining traffic fast-rejected as `429` — demonstrating Redis Lua throughput under contention. Raise `capacity` to `1000000` in `configs/config.docker.json` to benchmark full upstream proxying `p99`.)*

2. **Multi-Proxy Aggregate Load:**
   Run `hey` concurrently against `127.0.0.1:8081` and `127.0.0.1:8082`, then compare `aegis_http_request_duration_seconds_bucket` across `:9101/metrics` and `:9102/metrics`.

3. **Capture a Live CPU Profile Under Load:**
   While `hey` is running:
   ```bash
   go tool pprof -top "http://127.0.0.1:9101/debug/pprof/profile?seconds=10"
   ```
   Inspect time spent in `net/http` transport I/O vs structured JSON logging (`slog`) vs Redis `EVALSHA` round-trips.
