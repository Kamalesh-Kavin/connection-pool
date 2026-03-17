# connection-pool

A live connection pool monitor dashboard. Wraps an asyncpg pool with real instrumentation — measures acquire wait latency, tracks utilisation, streams metrics via SSE, and lets you trigger pool exhaustion, slow queries, and connection leaks to watch them happen in real time.

Part of an 18-month systems-programming learning roadmap. Project 3 of ~27.

---

## What it does

- Opens a real asyncpg connection pool with configurable `min_size` / `max_size`
- Records pool stats (size, idle, in-use, utilisation %) every second into a ring buffer
- Measures how long each `acquire()` call waited for a free connection
- Computes p50 / p95 / p99 latency percentiles across the last 5 minutes
- Streams live metrics to connected browsers via Server-Sent Events (SSE)
- Serves a vanilla-JS dashboard with live metric cards, a utilisation sparkline, and workload controls
- Exposes workload endpoints to deliberately exhaust, slow down, or leak the pool

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                     FastAPI (port 8003)                  │
│                                                          │
│   GET /                  → HTML dashboard                │
│   GET /health            → liveness + DB check           │
│   GET /metrics           → JSON snapshot                 │
│   GET /metrics/stream    → SSE stream (1 event/sec)      │
│   POST /workload/burst   → N concurrent slow queries     │
│   POST /workload/slow-query → hold 1 conn for N seconds  │
│   POST /workload/leak    → acquire and never release     │
│   POST /workload/stop    → cancel all workload tasks     │
└────────────────────────┬────────────────────────────────┘
                         │
          ┌──────────────▼──────────────┐
          │      InstrumentedPool        │
          │                              │
          │  wraps asyncpg.Pool          │
          │  setup hook → checkout start │
          │  reset hook → checkout end   │
          │  timed acquire() wrapper     │
          │  1-second sampler task       │
          └──────────────┬──────────────┘
                         │
          ┌──────────────▼──────────────┐
          │        MetricsStore          │
          │                              │
          │  deque(maxlen=300)           │
          │  5-min sliding window        │
          │  p50 / p95 / p99 on demand   │
          └─────────────────────────────┘

          ┌─────────────────────────────┐
          │       WorkloadRunner         │
          │                              │
          │  asyncio.Task set            │
          │  burst / slow_query / leak   │
          │  stop() cancels all tasks    │
          └─────────────────────────────┘
```

---

## Module breakdown

| File | Responsibility |
|---|---|
| `metrics_store.py` | Ring buffer + percentile math. Pure Python, no I/O. |
| `pool_monitor.py` | `InstrumentedPool` wrapper. Hooks into asyncpg lifecycle, measures wait latency, runs sampler loop. |
| `workloads.py` | `WorkloadRunner`. Manages background asyncio tasks for demo scenarios. |
| `server.py` | FastAPI app. Routes, lifespan (open/close pool), SSE generator. |
| `static/index.html` | Vanilla-JS dashboard. EventSource + Canvas sparkline. No build step. |

---

## Key decisions

### Why a wrapper instead of subclassing asyncpg.Pool?

`asyncpg.create_pool()` returns a private internal subclass. Subclassing it directly is fragile across versions. A thin delegation wrapper is more stable and easier to test — tests can inject their own `MetricsStore` instance.

### Why `deque(maxlen=300)`?

`collections.deque` with a max length automatically evicts the oldest entry when full — zero manual cleanup. At 1 sample/second, `maxlen=300` gives a 5-minute sliding window. Percentiles are computed on-demand over the current window (~300 items), which is fast enough that caching isn't worth the complexity.

### How instrumentation works

asyncpg exposes two pool-level callbacks:

- `setup(conn)` — called once when a **new** physical connection is opened
- `reset(conn)` — called each time a connection is **returned** to the pool

We also wrap `acquire()` with `time.perf_counter()` to measure the **wait time** — how long the caller was blocked waiting for a free slot. This is the most operationally useful metric: it tells you whether your pool is under pressure.

```
caller calls acquire()
    │
    ▼ t0 = perf_counter()
asyncpg blocks if all max_size connections are checked out
    │
    ▼ connection returned
    │ wait_ms = (perf_counter() - t0) * 1000
    ▼
connection handed to caller
```

### Pool exhaustion behaviour

When all `max_size` connections are checked out, `pool.acquire(timeout=N)` raises `asyncio.TimeoutError` after N seconds. There is no `PoolExhaustedError` — it's just a timeout. Without a timeout argument, the coroutine suspends indefinitely.

### Why asyncio.Task for workloads?

Workloads need to run concurrently without blocking the HTTP server. `asyncio.Task` lets them run in the same event loop. They're stored in a set so `POST /workload/stop` can cancel all of them at once. Each task registers a `done_callback` that removes it from the set automatically.

### Connection leak demo

asyncpg does **not** automatically return connections to the pool when the connection object is garbage-collected. You must either use `async with pool.acquire()` or explicitly call `pool.release(conn)`. The `leak` workload acquires a raw connection without releasing it — after `max_size` leaks the pool is fully exhausted. Leaked connections are not recoverable without restarting the server.

### SSE vs WebSocket

SSE is one-directional (server → browser) and dead simple — just a chunked HTTP response with `text/event-stream` content type. The dashboard only needs to receive metrics, not send them. WebSocket would add unnecessary complexity. `sse-starlette` handles the framing.

---

## What I learned

**Pool sizing is not obvious.** Setting `max_size` too low causes acquire timeouts under load. Too high wastes database resources (each Postgres connection uses ~5–10 MB RAM and a process slot). The right value depends on query duration and concurrency — the dashboard makes this visible.

**Wait latency is the right metric.** Pool size and utilisation tell you the current state. Wait latency tells you whether clients are suffering. A pool at 80% utilisation with p99 wait < 1ms is healthy. The same pool with p99 wait > 100ms means you need more connections.

**asyncio hooks vs subclassing.** asyncpg's `setup`/`reset` hooks are the right extension point for instrumentation. They give you a callback at exactly the right moments without touching asyncpg internals.

**Resource leaks are silent.** A connection that's acquired and never released just disappears from the idle count. The pool doesn't know it's leaked — it just sees fewer idle connections. The only signal is utilisation creeping up over time with no corresponding query load.

**asgi-lifespan is still required for tests.** `httpx`'s `ASGITransport` does not trigger FastAPI's startup/shutdown events. `LifespanManager` wraps the app and drives the lifespan context, ensuring the pool is open before any test request is sent. Same lesson from `txn-lab`.

---

## Setup

```bash
# Requires: Docker running, pg-explain-db container on port 5435
docker start pg-explain-db

cp .env.example .env   # or edit .env directly
uv sync

# Run the server
uv run python -m connection_pool.server
# → http://localhost:8003

# Run tests
uv run pytest tests/ -v
```

`.env`:
```
DATABASE_URL=postgresql://pgexplain:pgexplain@localhost:5435/pgexplain
POOL_MIN_SIZE=2
POOL_MAX_SIZE=10
```

---

## Dashboard walkthrough

1. Open `http://localhost:8003/` — metrics cards update every second
2. Click **Fire Burst** with concurrency=12, duration=3s — watch utilisation spike to 100% (pool has max 10), then drop back
3. Click **Run Slow Query** with duration=10s — watch one connection stay checked out for 10 seconds
4. Click **Leak Connection** repeatedly — watch idle count drop permanently after each click
5. Click **Stop All Workloads** — burst and slow-query tasks cancel; leaked connections remain gone
6. Watch the p95/p99 columns spike during burst, then settle
