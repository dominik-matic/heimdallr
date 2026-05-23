# Heimdallr

> *Watching every request* — a distributed gRPC rate-limiting sidecar in Go.

[![test](https://github.com/dominik-matic/heimdallr/actions/workflows/test.yml/badge.svg)](https://github.com/dominik-matic/heimdallr/actions/workflows/test.yml)
[![license](https://img.shields.io/github/license/dominik-matic/heimdallr)](LICENSE)
[![Go Report Card](https://goreportcard.com/badge/github.com/dominik-matic/heimdallr)](https://goreportcard.com/report/github.com/dominik-matic/heimdallr)

---

## Table of contents

- [Overview](#overview)
- [Features](#features)
- [Quick start](#quick-start)
- [Architecture](#architecture)
- [Algorithms](#algorithms)
- [Backends](#backends)
- [Configuration](#configuration)
- [Operations](#operations)
- [Development](#development)
- [Design decisions](#design-decisions)
- [Roadmap](#roadmap)

---

## Overview

Heimdallr is a sidecar service that other services consult to ask *"should I let this request through?"* It exposes a gRPC API, supports four rate-limiting algorithms, and can run with either an in-memory store (single-instance) or a Redis-backed store (distributed across many instances). Policies are configured via YAML and matched against request keys using glob patterns.

---

## Features

- **Four rate-limiting algorithms**: fixed window, token bucket, sliding window log, sliding window counter
- **Two interchangeable backends**: in-memory (with periodic GC) and Redis (with atomic Lua scripts)
- **Policy-driven dispatch**: YAML config with glob pattern matching on request keys
- **Hot reload**: automatic via fsnotify when the policy file changes, with `SIGHUP` as a manual fallback. Validate-before-apply — broken config never takes down a running service
- **Prometheus metrics**: per-policy request counter, latency histogram with backend-tuned buckets, no-match counter
- **`/healthz` endpoint** alongside `/metrics` on the ops port — ready for Kubernetes liveness probes out of the box
- **gRPC reflection** enabled for `grpcurl`-based debugging out of the box
- **Configurable via CLI flags, env vars, or built-in defaults** with consistent precedence
- **Graceful shutdown** on `SIGINT` / `SIGTERM`

---

## Quick start

```bash
git clone https://github.com/dominik-matic/heimdallr.git
cd heimdallr

# build via Makefile
make build

# or with raw go
go build -o heimdallr ./cmd/heimdallr

# Memory backend (default)
./heimdallr

# Or with Redis
HEIMDALLR_BACKEND=redis HEIMDALLR_REDIS_URL=redis://localhost:6379 ./heimdallr
```

The included [`policy.yml`](policy.yml) defines four policies. Hit them with `grpcurl`:

```bash
# Matches the "login" policy (sliding_log: 5/min)
grpcurl -plaintext -d '{"key":"user:alice:login"}' \
    localhost:50051 heimdallr.v1.RateLimiter/Check

# Matches the "search" policy (token_bucket: 200 max / 5 per second)
grpcurl -plaintext -d '{"key":"api:search:foo"}' \
    localhost:50051 heimdallr.v1.RateLimiter/Check

# Matches the catch-all "default" policy (fixed_window: 10/10s)
grpcurl -plaintext -d '{"key":"random:thing"}' \
    localhost:50051 heimdallr.v1.RateLimiter/Check
```

Scrape the metrics endpoint:

```bash
curl http://localhost:9090/metrics | grep heimdallr
```

---

## Architecture

```
                  ┌──────────────────────────────────┐
  gRPC request    │  grpcserver.Server               │
  ──────────────► │  protocol translation only       │
                  └─────────────────┬────────────────┘
                                    ▼
                  ┌──────────────────────────────────┐
                  │  dispatcher.Dispatcher           │
                  │  matches key → routes to Limiter │
                  │  (atomic.Pointer for hot-reload) │
                  └─────────────────┬────────────────┘
                                    ▼
                  ┌──────────────────────────────────┐
                  │  ratelimit.Limiter (facade)      │
                  │  observability + delegates       │
                  └─────────────────┬────────────────┘
                                    ▼
                  ┌──────────────────────────────────┐
                  │  ratelimit.Store (interface)     │
                  │  one atomic Consume() per algo   │
                  └──────────────┬───┬───────────────┘
                                 │   │
                       ┌─────────┘   └────────┐
                       ▼                      ▼
              ┌────────────────┐   ┌─────────────────┐
              │  memorystore   │   │  redisstore     │
              │  map + mutex   │   │  Lua scripts    │
              │  + GC goroutine│   │  on Redis       │
              └────────────────┘   └─────────────────┘
```

**Each layer has one job.** The gRPC server translates protocol, the dispatcher routes by key pattern, the Limiter is a thin facade for cross-cutting concerns (metrics), and the Store is the algorithm's atomic state machine.

The dependency graph is one-way: `grpcserver` → `dispatcher` → `ratelimit` ← `memorystore`/`redisstore`. 

---

## Algorithms

### Fixed window

A simple counter per `(key, window_index)`. Cheapest to operate but has a well-known **boundary burst flaw**: a client can fire `limit` requests at the end of one window and `limit` requests at the start of the next, briefly exceeding the intended rate. Good for loose, generous limits where boundary anomalies don't matter.

### Token bucket

A bucket of tokens that refills at a steady rate up to a maximum capacity. Each request consumes one token; denied if empty. **Allows bursts up to the bucket size** but enforces a smooth average rate. The right choice when you want to tolerate brief spikes but cap sustained throughput.

### Sliding window log

Maintains a timestamped record of every allowed request in the past window. Trims expired entries on each check. **Exact and rolling** — counts precisely (no approximation) and has no fixed-window boundary anomalies. Allows up to `limit` requests within any rolling window.

The key difference from token bucket is in *how capacity returns*. Token bucket refills at a constant rate regardless of how the tokens were spent. Sliding log's refill mirrors the spend pattern: fire 10 requests in a 2-second burst, and one full window later you'll get those 10 slots back over a matching 2-second span. Each request's slot ages out exactly `window` after it was made.

Uses more memory than the other algorithms (bounded by `limit` entries per key). The choice when "no more than N per N-second rolling window" is the literal semantic you want to enforce.

### Sliding window counter

A practical approximation of sliding window log that maintains only two counters (current window and previous window). At any moment, the estimated count is a weighted blend: `prev * (1 - elapsed/window) + curr`. **O(1) state per key, typically within 4% of the true count.** Good default for production use.

### What's *not* implemented

**Leaky bucket** is often listed alongside the above, but in the synchronous allow/deny model (where the rate limiter doesn't physically queue requests), it's functionally equivalent to token bucket. Implementing it would be a renamed copy without behavioral difference — so it was deliberately omitted.

---

## Backends

### Memory backend

- **Pros**: zero network latency (~microseconds per check), no external dependency
- **Cons**: state is single-instance, lost on restart, no coordination across replicas
- **Use when**: development, single-instance deployments, or when latency budget is microscopic

### Redis backend

- **Pros**: state survives restarts, multiple Heimdallr instances coordinate on the same counters, can leverage Redis Cluster for scaling
- **Cons**: adds network round-trip per request (~1ms typical for local Redis, higher for remote)
- **Use when**: any deployment with more than one Heimdallr instance, or when state persistence matters

Switching backends is a single environment variable (`HEIMDALLR_BACKEND=memory|redis`) — every other layer of the system stays identical. The `ratelimit.Store` interface makes them strict substitutes.

---

## Configuration

### CLI flags

| Flag | Default | Description |
|---|---|---|
| `--policy` | `./policy.yml` | Path to policy YAML file |
| `--port` | `50051` | Port for the gRPC server |
| `--opsport` | `9090` | Port for the ops endpoints (`/metrics`, `/healthz`) |
| `--backend` | `memory` | Backend: `memory` or `redis` |
| `--redisurl` | (none) | Redis connection URL (required for Redis backend) |
| `--gcinterval` | `1s` | GC sweep interval for memory backend |
| `--version` | — | Print version and exit |

### Environment variables

Each CLI flag has a corresponding env var. Precedence: **CLI flag > env var > default**.

| Variable | Equivalent flag |
|---|---|
| `HEIMDALLR_POLICY_PATH` | `--policy` |
| `HEIMDALLR_PORT` | `--port` |
| `HEIMDALLR_OPS_PORT` | `--opsport` |
| `HEIMDALLR_BACKEND` | `--backend` |
| `HEIMDALLR_REDIS_URL` | `--redisurl` |
| `HEIMDALLR_GC_INTERVAL` | `--gcinterval` |

### Policy file

YAML schema:

```yaml
policies:
  - name: login                    # for logging and metrics labels
    match: "user:*:login"          # glob pattern (path.Match)
    algorithm: sliding_log         # algorithm discriminator
    sliding_log:                   # algorithm-specific params block
      limit: 5
      window: 60s

  - name: search
    match: "api:search:*"
    algorithm: token_bucket
    token_bucket:
      limit: 200                   # max bucket capacity
      refill_rate: 5               # tokens per second (float)

  - name: api
    match: "api:*"
    algorithm: sliding_counter
    sliding_counter:
      limit: 1000
      window: 1m

  - name: default
    match: "*"                     # catch-all (must be last)
    algorithm: fixed_window
    fixed_window:
      limit: 10
      window: 10s
```

**Order matters**: the dispatcher evaluates top-to-bottom and stops at the first match. Put specific patterns above generic ones; `"*"` should always be last (or omitted if you want a `no_matching_policy` error to be a real signal).

**Window strings** use Go's `time.ParseDuration` syntax: `60s`, `1m`, `1h`, `500ms`, etc.

---

## Operations

### Prometheus metrics

The `/metrics` endpoint exposes:

| Metric | Type | Labels | What it tracks |
|---|---|---|---|
| `heimdallr_requests_total` | counter | `policy`, `allowed` | Every Check request, by policy name and allow/deny outcome |
| `heimdallr_check_duration_seconds` | histogram | `policy` | Latency of each Check, with custom backend-tuned buckets |
| `heimdallr_no_match_total` | counter | (none) | Requests whose key didn't match any policy |

**Sample PromQL queries**:

```promql
# Request rate per policy
rate(heimdallr_requests_total[1m])

# Deny rate per policy (% of requests being denied)
sum by (policy) (rate(heimdallr_requests_total{allowed="false"}[1m]))
/
sum by (policy) (rate(heimdallr_requests_total[1m]))

# p99 latency per policy
histogram_quantile(0.99, rate(heimdallr_check_duration_seconds_bucket[1m]))
```

**Cardinality is bounded** by the number of policies (typically 10-50). Keys are deliberately *not* in labels — that would create unbounded series.

### Health check

A `/healthz` endpoint is exposed on the same port as `/metrics`. Returns `200 OK` whenever the process is responding — sufficient for Kubernetes liveness probes:

```yaml
livenessProbe:
  httpGet:
    path: /healthz
    port: 9090
  initialDelaySeconds: 5
  periodSeconds: 10
```

The check is intentionally just a "process is alive" liveness signal. A future `/readyz` could add dependency-aware readiness (e.g., Redis ping for the Redis backend, dispatcher has entries) if richer signaling becomes needed.

### Hot reload

Two triggers, same behavior:

- **Automatic** — an fsnotify watcher reloads the policy file whenever it changes on disk (debounced 100ms to coalesce multi-event saves). The watcher tracks the parent directory rather than the file itself, so it handles atomic-write editor saves (vim, IDEs) and Kubernetes ConfigMap symlink swaps cleanly.
- **Manual** — send `SIGHUP` to the process: `kill -HUP $(pgrep heimdallr)`. Useful when you want to force reload without touching the file.

On reload (either path):
- The YAML is re-parsed and validated
- New limiters are constructed
- The dispatcher's entries are atomically swapped
- If anything fails, the old config stays in place and the error is logged — the service never enters a broken state

**What's preserved across reload**:
- Redis backend: yes — state lives in Redis (outside the process), so it survives both reloads and restarts.
- Memory backend: no — every reload builds fresh stores for every policy, so counters reset across the board. The displaced limiters are released so their sweeper goroutines exit cleanly. A future enhancement could reuse stores whose parameters haven't changed to preserve in-flight counters; not currently implemented.

### Deployment patterns

**Docker** (single-binary, scratch-friendly):

```dockerfile
FROM golang:1.25 AS build
WORKDIR /src
COPY . .
RUN go build -o /heimdallr ./cmd/heimdallr

FROM gcr.io/distroless/static
COPY --from=build /heimdallr /heimdallr
COPY policy.yml /etc/heimdallr/policy.yml
ENV HEIMDALLR_POLICY_PATH=/etc/heimdallr/policy.yml
EXPOSE 50051 9090
ENTRYPOINT ["/heimdallr"]
```

**Kubernetes**: mount the policy YAML as a `ConfigMap`, set `HEIMDALLR_POLICY_PATH` to point at it. ConfigMap updates propagate automatically — the fsnotify watcher picks up the symlink swap that kubelet performs when the ConfigMap is updated, no pod restart or external sidecar needed.

**systemd**: standard service unit pointing at the binary with `EnvironmentFile=` for configuration.

### Graceful shutdown

`SIGINT` or `SIGTERM` triggers an ordered shutdown:

1. Metrics HTTP server is closed via `http.Server.Shutdown(ctx)` (5-second deadline) — in-flight Prometheus scrapes complete, no new connections accepted.
2. The gRPC server is closed via `grpcServer.GracefulStop()` — in-flight Check requests complete, no new connections accepted.
3. The process exits.

The order matters: gRPC's `GracefulStop` is what unblocks `main()`, so anything that needs to complete before the process dies must run first. Metrics shutdown is fast (scrapes are short), so the practical ordering cost is negligible.

---

## Development

```bash
# Build via the Makefile — injects the version from `git describe`
make build

# Or with raw go (Version stays "dev")
go build ./cmd/heimdallr

# Run with verbose flag help
./heimdallr --help

# Run with custom config
./heimdallr --policy=./policy.yml --port=50052
```

The Makefile's `build` target uses `-ldflags "-X main.Version=$(git describe --tags --always --dirty)"` so released binaries self-identify. Bare `go build` skips the ldflags and the binary reports `dev`.

### Adding a new algorithm

The architecture is deliberately additive. To add a new algorithm (say, `leaky_bucket`):

1. **Create memory store**: `internal/store/memorystore/leakybucket.go` — implement `Consume(ctx, key) → (bool, int64, int64, error)` and satisfy `ratelimit.Store`
2. **Create Redis store**: `internal/store/redisstore/leakybucket.go` + `leakybucket.lua` — same interface
3. **Add the params struct** in [`internal/policy/policy.go`](internal/policy/policy.go)
4. **Add the algorithm case** in `BuildLimiterFromPolicy` in [`cmd/heimdallr/build.go`](cmd/heimdallr/build.go)

No changes to the dispatcher, the Limiter, the gRPC server, or main.go. That's the architectural payoff.

---

## Design decisions

This is the section worth your time if you're reading critically.

### Unified `Store` interface + thin `Limiter` facade

All four algorithms expose the same interface: `Consume(ctx, key) → (bool, int64, int64, error)`. Behind it sits a thin `Limiter` facade that adds observability (Prometheus instrumentation), validates inputs at construction, and packages the tuple result into a `CheckResult`.

The facade is genuinely thin. I considered deleting it and letting the dispatcher call stores directly — but the facade is the natural home for cross-cutting concerns, and Prometheus instrumentation now cashes in on that design choice. See [`internal/ratelimit/limiter.go`](internal/ratelimit/limiter.go).

### Each algorithm has *one* atomic operation

Rather than exposing low-level read/write primitives on the Store and trusting callers to compose them atomically, each store exposes one method whose entire body is atomic. For memory stores, that's a mutex-guarded function body; for Redis, it's a single Lua script. This means **the atomicity boundary is the method call**, and no caller can accidentally race.

### Per-policy stores, not shared

If two policies use the same algorithm but different parameters (limit, window, refill rate), they need separate state. The simplest correct design is one store per policy. Per-policy isolation also prevents "user heavy on `:login` affecting `:register`" cross-policy contamination, even when their parameters are identical.

### Swap-map trick for fixed window

Fixed window has the elegant property that **window boundaries are discrete reset points**. I exploit this: the memory store keeps a single map of counts, and on a new window simply replaces it (`clear(f.counts)`). No expiry tracking, no GC goroutine — the data structure naturally turns over with time. See [`internal/store/memorystore/fixedwindow.go`](internal/store/memorystore/fixedwindow.go).

### Clock injection for testability

Memory stores accept a `Clock` interface so tests can inject a `FakeClock` and simulate elapsed time without `time.Sleep`. The Redis side uses `redis.call('TIME')` internally — this eliminates clock skew across multiple Heimdallr replicas hitting the same Redis (they all read the same authoritative clock). See [`internal/clock/clock.go`](internal/clock/clock.go).

### Monotonic clock for token bucket

`time.Now()` returns a `time.Time` carrying both wall-clock and monotonic-clock readings. Using `now.Sub(bucket.lastRefill).Seconds()` for elapsed-time math automatically uses the monotonic component — immune to NTP corrections and clock jumps that could otherwise penalize users for events outside their control.

### `atomic.Pointer[[]Entry]` in the dispatcher

The dispatcher stores its policy entries in an atomic pointer rather than a plain slice field. This made hot-reload a ~3-line addition rather than a synchronization-heavy refactor: `Reload()` validates new entries, then atomically swaps the pointer. Readers (the hot `Check()` path) are lock-free and always see a consistent snapshot. See [`internal/dispatcher/dispatcher.go`](internal/dispatcher/dispatcher.go).

### First-match-wins dispatching

Policies are evaluated top-to-bottom; the first matching pattern wins. This means **two policies can never operate on the same key simultaneously**, which dissolves a class of potential collision concerns (notably: no need for per-policy key namespacing in the underlying Redis keyspace, because no two stores ever write the same key for the same request).

### Custom Prometheus histogram buckets

Default Prometheus buckets are tuned for HTTP latencies — useless for a service whose memory backend takes ~5-20 microseconds per call. I use a custom 11-bucket scheme spanning **5µs → 1s**, giving meaningful resolution for both regimes:
- 5µs / 20µs / 100µs distinguish memory-backend tiers
- 500µs / 1ms / 5ms cover typical Redis latencies
- 10ms / 50ms / 100ms / 500ms / 1s catch degraded states

See [`internal/metrics/metrics.go`](internal/metrics/metrics.go).

---

## Roadmap

These are deliberately deferred from v1, not oversights:

- **Sharded locking in memory stores** — current memory stores hold a single mutex over the entire counters map. Under millions of unique keys, the sweep loop could pause request-serving briefly. The planned fix is a 256-way sharded map (hash-of-key → shard index), with each shard having its own mutex. The empty [`internal/store/memorystore/gc.go`](internal/store/memorystore/gc.go) file is a placeholder for shared sweeper infrastructure that would emerge from this refactor.
- **TLS for the gRPC server** — currently plaintext, fine for in-cluster/sidecar use, but production deployments should add mTLS for defense-in-depth.
- **Integration tests** — unit tests cover the memory stores (with `FakeClock`-driven time control), the `Limiter` facade and its Prometheus instrumentation, the dispatcher (including a race-detector test for concurrent `Check` + `Reload`), policy parsing, the clock, and `cmd/heimdallr` config resolution & limiter construction. Still missing: integration tests for the gRPC layer (`internal/grpcserver`) and the Redis stores (`internal/store/redisstore`) — the latter would be cleanest using `miniredis` or a containerized Redis in CI.
- **Redis integration improvements** — the current client connects to a single Redis instance via URL with the standard go-redis defaults. Production deployments often want more: Sentinel-based HA (auto-failover), Cluster mode for horizontal sharding, TLS overrides for self-signed certs / custom CAs, background health monitoring with `/healthz` integration, rate-limiter-specific retry policies (e.g., "fail fast" — a delayed deny is sometimes worse than a fast denial), pool/command-level Prometheus metrics via `redisotel`, and read-replica routing for observability queries. Each item is enumerated as a commented future enhancement in [`internal/store/redisstore/client.go`](internal/store/redisstore/client.go).
