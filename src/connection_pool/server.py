"""
server.py — FastAPI application: routes, lifespan, SSE stream.

Port: 8003  (pg-explain=8001, txn-lab=8002)

Endpoints:
  GET  /                      — HTML dashboard (served from static/index.html)
  GET  /health                — liveness + DB round-trip check
  GET  /metrics               — single JSON snapshot of current pool state
  GET  /metrics/stream        — SSE stream; pushes a metric event every second
  POST /workload/burst        — fire N concurrent slow queries
  POST /workload/slow-query   — hold one connection for N seconds
  POST /workload/leak         — acquire N connections and never release them
  POST /workload/stop         — cancel all running workload tasks

Design notes:
- The InstrumentedPool and WorkloadRunner are singletons stored as app.state
  attributes. FastAPI's lifespan context manager opens them on startup and
  closes them on shutdown. This avoids global variables and makes the objects
  injectable in tests.
- SSE uses sse-starlette's EventSourceResponse. The generator yields one
  event per second, reading from the MetricsStore (which the background
  sampler keeps fresh).
- All workload POST bodies are optional Pydantic models so parameters have
  sensible defaults and show up in the automatic /docs UI.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path

from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from sse_starlette.sse import EventSourceResponse

from connection_pool.metrics_store import MetricsStore
from connection_pool.pool_monitor import InstrumentedPool
from connection_pool.workloads import WorkloadRunner

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s — %(message)s",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Config from .env
# ---------------------------------------------------------------------------
load_dotenv()

DATABASE_URL: str = os.getenv(
    "DATABASE_URL",
    "postgresql://pgexplain:pgexplain@localhost:5435/pgexplain",
)
POOL_MIN_SIZE: int = int(os.getenv("POOL_MIN_SIZE", "2"))
POOL_MAX_SIZE: int = int(os.getenv("POOL_MAX_SIZE", "10"))

# Path to the static HTML dashboard file.
STATIC_DIR = Path(__file__).parent / "static"

# ---------------------------------------------------------------------------
# Lifespan — open pool on startup, close on shutdown
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    FastAPI lifespan context manager.
    Everything before `yield` runs on startup; everything after on shutdown.

    We store the monitor and runner on app.state so route handlers can access
    them via `request.app.state.monitor` — no module-level globals needed.
    """
    logger.info(
        "Starting connection-pool with min=%d max=%d",
        POOL_MIN_SIZE, POOL_MAX_SIZE,
    )
    store = MetricsStore()
    monitor = InstrumentedPool(
        dsn=DATABASE_URL,
        min_size=POOL_MIN_SIZE,
        max_size=POOL_MAX_SIZE,
        store=store,
    )
    await monitor.open()
    runner = WorkloadRunner(monitor)

    app.state.monitor = monitor
    app.state.runner = runner
    app.state.store = store

    logger.info("Pool open. Dashboard at http://localhost:8003/")
    yield

    # Shutdown: stop all workload tasks first, then close the pool.
    logger.info("Shutting down — stopping workloads and closing pool")
    await runner.stop()
    await monitor.close()
    logger.info("Pool closed.")


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------

app = FastAPI(
    title="Connection Pool Monitor",
    description=(
        "Live dashboard for an asyncpg connection pool. "
        "Watch pool utilisation, acquire latency, and trigger workloads "
        "to see exhaustion, slow queries, and connection leaks in real time."
    ),
    version="0.1.0",
    lifespan=lifespan,
)

# ---------------------------------------------------------------------------
# Helper — get typed app.state objects from a request
# ---------------------------------------------------------------------------

def _monitor(request: Request) -> InstrumentedPool:
    return request.app.state.monitor

def _runner(request: Request) -> WorkloadRunner:
    return request.app.state.runner

def _store(request: Request) -> MetricsStore:
    return request.app.state.store


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.get("/", response_class=HTMLResponse, include_in_schema=False)
async def dashboard() -> HTMLResponse:
    """
    Serve the vanilla-JS dashboard from static/index.html.
    No build step — the HTML file uses a <script> tag with an EventSource
    that connects to /metrics/stream.
    """
    html_path = STATIC_DIR / "index.html"
    if not html_path.exists():
        raise HTTPException(status_code=404, detail="Dashboard not built yet")
    return HTMLResponse(content=html_path.read_text(), status_code=200)


@app.get("/health")
async def health(request: Request) -> dict:
    """
    Liveness check. Verifies the pool can run a trivial query.
    Returns 200 if healthy, 503 if the DB is unreachable.
    """
    monitor = _monitor(request)
    try:
        async with monitor.acquire(timeout=3) as conn:
            result = await conn.fetchval("SELECT 1")
        return {"status": "ok", "db_check": result}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"DB check failed: {exc}")


@app.get("/metrics")
async def metrics(request: Request) -> dict:
    """
    Return a single JSON snapshot of the current pool state plus percentiles.
    """
    return _store(request).summary()


# ---------------------------------------------------------------------------
# SSE stream
# ---------------------------------------------------------------------------

@app.get("/metrics/stream")
async def metrics_stream(request: Request):
    """
    Server-Sent Events endpoint. Pushes one 'metrics' event per second.

    The JavaScript dashboard connects here with:
        const es = new EventSource("/metrics/stream");
        es.addEventListener("metrics", e => { ... JSON.parse(e.data) ... });

    The generator loop runs until the client disconnects (request.is_disconnected).
    sse-starlette handles the SSE framing (data: ...\n\n).
    """
    store = _store(request)

    async def event_generator():
        while True:
            if await request.is_disconnected():
                logger.debug("SSE client disconnected")
                break
            snapshot = store.summary()
            yield {
                "event": "metrics",
                "data": json.dumps(snapshot),
            }
            await asyncio.sleep(1)

    return EventSourceResponse(event_generator())


# ---------------------------------------------------------------------------
# Workload request bodies
# ---------------------------------------------------------------------------

class BurstRequest(BaseModel):
    concurrency: int = 10   # how many concurrent connections to open
    duration: float = 3.0   # how long each holds its connection (seconds)


class SlowQueryRequest(BaseModel):
    duration: float = 10.0  # seconds to hold the connection via pg_sleep


class LeakRequest(BaseModel):
    count: int = 1          # how many connections to leak


# ---------------------------------------------------------------------------
# Workload routes
# ---------------------------------------------------------------------------

@app.post("/workload/burst")
async def workload_burst(request: Request, body: BurstRequest = BurstRequest()) -> dict:
    """
    Fire `concurrency` concurrent connections, each holding for `duration`
    seconds. If concurrency > max_size the pool exhausts — callers queue.

    Watch /metrics/stream to see utilisation spike to 100%.
    """
    count = _runner(request).burst(
        concurrency=body.concurrency,
        duration=body.duration,
    )
    return {"started": count, "concurrency": body.concurrency, "duration": body.duration}


@app.post("/workload/slow-query")
async def workload_slow_query(
    request: Request, body: SlowQueryRequest = SlowQueryRequest()
) -> dict:
    """
    Hold one connection for `duration` seconds via pg_sleep().
    Simulates a slow or stuck query tying up a pool slot.
    """
    count = _runner(request).slow_query(duration=body.duration)
    return {"started": count, "duration": body.duration}


@app.post("/workload/leak")
async def workload_leak(request: Request, body: LeakRequest = LeakRequest()) -> dict:
    """
    Acquire `count` connections and NEVER return them to the pool.
    After `max_size` leaks, the pool is fully exhausted.

    This demonstrates why `async with pool.acquire()` (not bare acquire) is
    critical in production code.
    """
    count = _runner(request).leak(count=body.count)
    return {"started": count, "leaked": body.count}


@app.post("/workload/stop")
async def workload_stop(request: Request) -> dict:
    """
    Cancel all running workload tasks. Note: leaked connections are NOT
    returned to the pool — you must restart the server to recover from leaks.
    """
    cancelled = await _runner(request).stop()
    return {"cancelled": cancelled}


# ---------------------------------------------------------------------------
# Dev entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "connection_pool.server:app",
        host="0.0.0.0",
        port=8003,
        reload=True,
    )
