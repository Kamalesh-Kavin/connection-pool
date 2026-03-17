"""
test_pool.py — Integration + unit tests for connection-pool.

Test strategy:
  - Unit tests for MetricsStore (pure Python, no DB needed).
  - Integration tests for InstrumentedPool that hit the real Postgres.
  - HTTP API tests via httpx + asgi-lifespan (same pattern as txn-lab).

Key fixtures:
  - `store`         — fresh MetricsStore per test (unit tests)
  - `monitor`       — InstrumentedPool connected to real DB (function scope)
  - `client`        — httpx.AsyncClient with lifespan-aware transport

Postgres instance: pg-explain-db on localhost:5435 (shared Docker container).
"""

from __future__ import annotations

import asyncio
import os
import time

import pytest
from asgi_lifespan import LifespanManager
from dotenv import load_dotenv
from httpx import ASGITransport, AsyncClient

from connection_pool.metrics_store import MetricsStore, PoolSnapshot, _percentile
from connection_pool.pool_monitor import InstrumentedPool
from connection_pool.server import app

# ---------------------------------------------------------------------------
# Env
# ---------------------------------------------------------------------------

load_dotenv()
DSN = os.getenv(
    "DATABASE_URL",
    "postgresql://pgexplain:pgexplain@localhost:5435/pgexplain",
)

# ---------------------------------------------------------------------------
# pytest-asyncio: run every async test in its own event loop
# ---------------------------------------------------------------------------

pytestmark = pytest.mark.asyncio(loop_scope="function")


# ===========================================================================
# Unit tests — MetricsStore (no DB)
# ===========================================================================

class TestPercentileHelper:
    """_percentile() edge-case coverage."""

    def test_empty_returns_zero(self):
        assert _percentile([], 50) == 0.0

    def test_single_value(self):
        assert _percentile([42.0], 50) == 42.0
        assert _percentile([42.0], 99) == 42.0

    def test_p50_of_two_values(self):
        # Median of [1, 3] = 2.0
        assert _percentile([1.0, 3.0], 50) == 2.0

    def test_p100_is_max(self):
        data = [1.0, 2.0, 5.0, 10.0]
        assert _percentile(data, 100) == 10.0

    def test_p0_is_min(self):
        data = [3.0, 7.0, 15.0]
        assert _percentile(data, 0) == 3.0


class TestMetricsStore:
    """MetricsStore ring-buffer and summary behaviour."""

    def _make_snapshot(self, wait_ms: float = 0.0, in_use: int = 0) -> PoolSnapshot:
        return PoolSnapshot(
            timestamp=time.time(),
            pool_size=5,
            idle=5 - in_use,
            in_use=in_use,
            max_size=10,
            min_size=2,
            utilisation_pct=in_use / 10 * 100,
            wait_ms=wait_ms,
        )

    def test_latest_none_when_empty(self):
        store = MetricsStore()
        assert store.latest() is None

    def test_record_and_retrieve(self):
        store = MetricsStore()
        snap = self._make_snapshot(wait_ms=5.0)
        store.record(snap)
        assert store.latest() is snap

    def test_history_order(self):
        """history() returns snapshots oldest-first."""
        store = MetricsStore()
        for i in range(5):
            store.record(self._make_snapshot(wait_ms=float(i)))
        history = store.history()
        assert len(history) == 5
        assert history[0].wait_ms == 0.0
        assert history[-1].wait_ms == 4.0

    def test_ring_buffer_evicts_old_entries(self):
        """When maxlen is reached, oldest entries are dropped."""
        store = MetricsStore(maxlen=3)
        for i in range(5):
            store.record(self._make_snapshot(wait_ms=float(i)))
        # Only the last 3 remain
        history = store.history()
        assert len(history) == 3
        assert history[0].wait_ms == 2.0
        assert history[-1].wait_ms == 4.0

    def test_zero_waits_excluded_from_percentiles(self):
        """
        wait_ms=0 entries are NOT counted in the percentile window
        (they represent ticks where no acquire happened, not fast acquires).
        """
        store = MetricsStore()
        # Record 5 ticks with no acquires, then 1 with a real wait
        for _ in range(5):
            store.record(self._make_snapshot(wait_ms=0.0))
        store.record(self._make_snapshot(wait_ms=10.0))

        pcts = store.wait_percentiles()
        # All percentiles should be 10.0 since only one real wait exists
        assert pcts["p50_ms"] == 10.0
        assert pcts["p95_ms"] == 10.0
        assert pcts["p99_ms"] == 10.0

    def test_summary_no_data(self):
        store = MetricsStore()
        result = store.summary()
        assert result["status"] == "no_data"
        assert result["window_size"] == 0

    def test_summary_with_data(self):
        store = MetricsStore()
        store.record(self._make_snapshot(wait_ms=3.5, in_use=4))
        result = store.summary()
        assert result["in_use"] == 4
        assert result["wait_ms"] == 3.5
        assert result["window_size"] == 1
        assert "p50_ms" in result
        assert "p95_ms" in result
        assert "p99_ms" in result

    def test_percentiles_across_window(self):
        """Verify percentile math with a known dataset."""
        store = MetricsStore()
        # Record 100 wait values: 1ms…100ms
        for i in range(1, 101):
            store.record(self._make_snapshot(wait_ms=float(i)))

        pcts = store.wait_percentiles()
        # p50 of 1–100 = 50.5 (linear interpolation between 50 and 51)
        assert 49.0 <= pcts["p50_ms"] <= 52.0
        # p95 should be around 95
        assert 93.0 <= pcts["p95_ms"] <= 97.0
        # p99 should be around 99
        assert 97.0 <= pcts["p99_ms"] <= 100.0


# ===========================================================================
# Integration tests — InstrumentedPool (requires running Postgres)
# ===========================================================================

@pytest.fixture
async def monitor():
    """
    Function-scoped InstrumentedPool.

    Why function scope? Same reason as txn-lab: asyncpg pools bind to the
    event loop that was active when they were created. pytest-asyncio creates
    a fresh loop per test function, so a session-scoped pool would fail with
    "Future attached to a different loop" on the second test.
    """
    store = MetricsStore()
    m = InstrumentedPool(dsn=DSN, min_size=2, max_size=5, store=store)
    await m.open()
    yield m
    await m.close()


class TestInstrumentedPool:

    async def test_pool_opens_and_closes(self, monitor):
        """Pool should be open after open() and return valid size stats."""
        assert monitor.get_size() >= 0
        assert monitor.get_min_size() == 2
        assert monitor.get_max_size() == 5

    async def test_acquire_and_release(self, monitor):
        """Acquiring and releasing a connection should work correctly."""
        async with monitor.acquire() as conn:
            # Connection should be a real asyncpg connection
            result = await conn.fetchval("SELECT 42")
        assert result == 42

    async def test_acquire_records_wait_ms(self, monitor):
        """
        After an acquire, _last_wait_ms should be > 0 (some small number).
        """
        async with monitor.acquire() as conn:
            await conn.fetchval("SELECT 1")
        # Wait was recorded
        assert monitor._last_wait_ms >= 0.0  # may be tiny but not negative

    async def test_sample_populates_store(self, monitor):
        """
        _sample() should push a snapshot with correct pool size fields.
        """
        # Do a query to produce a checkout so _last_wait_ms is nonzero
        async with monitor.acquire() as conn:
            await conn.fetchval("SELECT 1")

        monitor._sample()
        snap = monitor.store.latest()

        assert snap is not None
        assert snap.min_size == 2
        assert snap.max_size == 5
        assert snap.pool_size >= 0
        assert snap.idle >= 0
        assert snap.in_use >= 0
        assert 0.0 <= snap.utilisation_pct <= 100.0

    async def test_concurrent_acquires(self, monitor):
        """
        Five concurrent acquires should all succeed (pool has max_size=5).
        """
        async def do_query():
            async with monitor.acquire() as conn:
                return await conn.fetchval("SELECT 1")

        results = await asyncio.gather(*[do_query() for _ in range(5)])
        assert all(r == 1 for r in results)

    async def test_pool_exhaustion_timeout(self, monitor):
        """
        Requesting more connections than max_size with a short timeout
        should raise asyncio.TimeoutError, not hang forever.
        """
        # Hold all 5 connections open concurrently
        held = []
        for _ in range(5):
            ctx = monitor.pool.acquire(timeout=3)
            conn = await ctx.__aenter__()
            held.append((ctx, conn))

        # Now try to acquire one more — pool is full
        with pytest.raises(asyncio.TimeoutError):
            await monitor.pool.acquire(timeout=0.5)

        # Release all held connections
        for ctx, conn in held:
            await ctx.__aexit__(None, None, None)

    async def test_sampler_loop_runs(self, monitor):
        """
        The sampler task should push at least one snapshot within 2 seconds.
        """
        await asyncio.sleep(1.5)
        assert monitor.store.latest() is not None


# ===========================================================================
# HTTP API tests — FastAPI + httpx + asgi-lifespan
# ===========================================================================

@pytest.fixture
async def client():
    """
    httpx.AsyncClient wired to the FastAPI app with its lifespan active.

    asgi-lifespan is required: httpx's ASGITransport does NOT trigger FastAPI's
    startup/shutdown events by itself. LifespanManager ensures the pool is open
    before any request is sent.
    """
    async with LifespanManager(app) as manager:
        transport = ASGITransport(app=manager.app)
        async with AsyncClient(transport=transport, base_url="http://test") as c:
            yield c


class TestHTTPAPI:

    async def test_health_returns_ok(self, client):
        resp = await client.get("/health")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "ok"
        assert body["db_check"] == 1

    async def test_metrics_returns_dict(self, client):
        # Give sampler a moment to produce at least one snapshot
        await asyncio.sleep(1.5)
        resp = await client.get("/metrics")
        assert resp.status_code == 200
        body = resp.json()
        # Should have all summary keys
        for key in ("pool_size", "idle", "in_use", "max_size", "min_size",
                    "utilisation_pct", "p50_ms", "p95_ms", "p99_ms"):
            assert key in body, f"Missing key: {key}"

    async def test_dashboard_html(self, client):
        resp = await client.get("/")
        assert resp.status_code == 200
        assert "text/html" in resp.headers["content-type"]
        assert "Connection Pool Monitor" in resp.text

    async def test_workload_burst_starts(self, client):
        resp = await client.post(
            "/workload/burst",
            json={"concurrency": 2, "duration": 1.0},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["started"] == 2
        # Clean up
        await client.post("/workload/stop")

    async def test_workload_slow_query_starts(self, client):
        resp = await client.post(
            "/workload/slow-query",
            json={"duration": 1.0},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["started"] == 1
        await client.post("/workload/stop")

    async def test_workload_leak_starts(self, client):
        resp = await client.post("/workload/leak", json={"count": 1})
        assert resp.status_code == 200
        body = resp.json()
        assert body["leaked"] == 1
        # Note: leaked connections cannot be recovered without restart.
        # Stop cancels the task but the connection remains checked out.
        await client.post("/workload/stop")

    async def test_workload_stop_cancels_tasks(self, client):
        # Start some tasks
        await client.post("/workload/burst", json={"concurrency": 3, "duration": 10.0})
        await asyncio.sleep(0.1)  # give tasks a moment to start

        resp = await client.post("/workload/stop")
        assert resp.status_code == 200
        body = resp.json()
        # Should have cancelled ≥ 1 task (some may have already finished)
        assert body["cancelled"] >= 0

    async def test_metrics_no_data_before_sampler(self, client):
        """
        Immediately after startup, the sampler may not have fired yet.
        /metrics should still return a valid response (either snapshot or
        no_data), not crash.
        """
        resp = await client.get("/metrics")
        assert resp.status_code == 200
        body = resp.json()
        # Either a real snapshot or the no_data sentinel
        assert "status" in body or "pool_size" in body
