"""
pool_monitor.py — Instrumented wrapper around an asyncpg connection pool.

Why a wrapper instead of subclassing asyncpg.Pool?
  asyncpg.Pool is created via asyncpg.create_pool() which returns a private
  subclass. Subclassing it directly is fragile across asyncpg versions.
  A thin wrapper that delegates to the real pool is simpler and more stable.

How instrumentation works:
  asyncpg.create_pool() accepts two optional callbacks:
    - setup(conn):  called once when a NEW physical connection is established.
                    We record the checkout start time here.
    - reset(conn):  called each time a connection is RETURNED to the pool
                    (before it goes back to idle). We compute checkout duration
                    here and push it to the MetricsStore.

  Additionally, we wrap acquire() with time.perf_counter() to measure how long
  a caller *waited* to get a connection from the pool. This is different from
  checkout duration — wait time tells us about pool pressure (were all
  connections busy?), while checkout duration tells us about query length.

  We use a dict keyed by connection id() to track checkout start times so that
  concurrent checkouts don't interfere with each other.

Sampler loop:
  A background asyncio.Task calls _sample() every second and pushes a
  PoolSnapshot to the MetricsStore. This is what the SSE endpoint reads.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import asyncpg

from connection_pool.metrics_store import MetricsStore, PoolSnapshot


class InstrumentedPool:
    """
    Wraps an asyncpg Pool to record per-connection timing and pool-level stats.

    Usage:
        monitor = InstrumentedPool(dsn, min_size=2, max_size=10)
        await monitor.open()
        async with monitor.acquire() as conn:
            await conn.fetchval("SELECT 1")
        await monitor.close()
    """

    def __init__(
        self,
        dsn: str,
        min_size: int = 2,
        max_size: int = 10,
        store: MetricsStore | None = None,
    ) -> None:
        self.dsn = dsn
        self.min_size = min_size
        self.max_size = max_size
        # If no store is injected, create one (makes testing easier — tests
        # can pass their own store and inspect it directly).
        self.store: MetricsStore = store or MetricsStore()

        # The real asyncpg pool — set by open().
        self._pool: asyncpg.Pool | None = None

        # Maps connection id() → checkout start time (perf_counter seconds).
        # Used by the reset hook to compute checkout duration.
        self._checkout_start: dict[int, float] = {}

        # The background sampling task (set by open(), cancelled by close()).
        self._sampler_task: asyncio.Task | None = None

        # Last acquire wait measured in the *timed_acquire* wrapper.
        # Written by acquire(), read by _sample(). A single float is safe to
        # read/write without a lock in CPython (GIL), but we reset it after
        # reading so each sample only reflects the *most recent* wait.
        self._last_wait_ms: float = 0.0

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def open(self) -> None:
        """Create the asyncpg pool and start the sampler loop."""
        self._pool = await asyncpg.create_pool(
            self.dsn,
            min_size=self.min_size,
            max_size=self.max_size,
            setup=self._on_setup,     # called when a new physical conn opens
            reset=self._on_reset,     # called when a conn is returned to pool
        )
        # Start the 1-second sampler in the background.
        self._sampler_task = asyncio.create_task(self._sampler_loop())

    async def close(self) -> None:
        """Cancel the sampler task and gracefully close the pool."""
        if self._sampler_task:
            self._sampler_task.cancel()
            try:
                await self._sampler_task
            except asyncio.CancelledError:
                pass
        if self._pool:
            await self._pool.close()

    # ------------------------------------------------------------------
    # asyncpg hooks
    # ------------------------------------------------------------------

    async def _on_setup(self, conn: asyncpg.Connection) -> None:
        """
        Called by asyncpg when a brand-new physical connection is established.
        Record the time so _on_reset can compute how long it was checked out.
        """
        self._checkout_start[id(conn)] = time.perf_counter()

    async def _on_reset(self, conn: asyncpg.Connection) -> None:
        """
        Called by asyncpg just before a connection is returned to the idle pool.
        Computes and discards the checkout duration (we primarily care about
        wait latency for this dashboard, but you could extend this to track
        query duration per connection).
        """
        start = self._checkout_start.pop(id(conn), None)
        if start is not None:
            # checkout_ms = (time.perf_counter() - start) * 1000
            # Could store this in a separate ring buffer if needed.
            pass

    # ------------------------------------------------------------------
    # Instrumented acquire
    # ------------------------------------------------------------------

    def acquire(self, *, timeout: float | None = None):
        """
        Return an async context manager that times how long we wait for a
        connection. The measured wait time is saved and picked up by the next
        _sample() tick.

        Example:
            async with pool_monitor.acquire() as conn:
                result = await conn.fetchval("SELECT 1")
        """
        return _TimedAcquire(self, timeout=timeout)

    # ------------------------------------------------------------------
    # Pool stats helpers (thin delegation to asyncpg internals)
    # ------------------------------------------------------------------

    @property
    def pool(self) -> asyncpg.Pool:
        """The underlying asyncpg Pool (raises if not yet opened)."""
        if self._pool is None:
            raise RuntimeError("InstrumentedPool.open() has not been called")
        return self._pool

    def get_size(self) -> int:
        """Total open connections (idle + in-use)."""
        return self._pool.get_size()  # type: ignore[union-attr]

    def get_idle_size(self) -> int:
        """Connections currently idle (waiting in the pool)."""
        return self._pool.get_idle_size()  # type: ignore[union-attr]

    def get_min_size(self) -> int:
        return self.min_size

    def get_max_size(self) -> int:
        return self.max_size

    # ------------------------------------------------------------------
    # Sampler loop
    # ------------------------------------------------------------------

    async def _sampler_loop(self) -> None:
        """
        Push one PoolSnapshot to the MetricsStore every second.
        Runs as a background Task; cancelled by close().
        """
        while True:
            await asyncio.sleep(1)
            self._sample()

    def _sample(self) -> None:
        """
        Read current pool stats, build a PoolSnapshot, and record it.
        Called from the sampler loop (and directly from tests).
        """
        if self._pool is None:
            return

        pool_size = self.get_size()
        idle = self.get_idle_size()
        in_use = max(pool_size - idle, 0)  # guard against transient negatives
        max_size = self.get_max_size()
        utilisation = (in_use / max_size * 100) if max_size > 0 else 0.0

        # Drain the last-wait accumulator so each sample captures the most
        # recent acquire wait since the previous sample.
        wait_ms = self._last_wait_ms
        self._last_wait_ms = 0.0

        snapshot = PoolSnapshot(
            timestamp=time.time(),
            pool_size=pool_size,
            idle=idle,
            in_use=in_use,
            max_size=max_size,
            min_size=self.get_min_size(),
            utilisation_pct=round(utilisation, 2),
            wait_ms=round(wait_ms, 3),
        )
        self.store.record(snapshot)


# ---------------------------------------------------------------------------
# Helper context-manager for timed acquire
# ---------------------------------------------------------------------------

class _TimedAcquire:
    """
    Async context manager returned by InstrumentedPool.acquire().

    Measures wall-clock time from __aenter__ entry to the moment asyncpg
    returns a connection. This is the "wait time" — how long the caller was
    blocked waiting for a free slot in the pool.
    """

    def __init__(self, monitor: InstrumentedPool, timeout: float | None) -> None:
        self._monitor = monitor
        self._timeout = timeout
        self._conn: asyncpg.Connection | None = None
        # asyncpg's acquire() returns a context manager too; we hold a
        # reference so we can exit it in __aexit__.
        self._ctx: Any = None

    async def __aenter__(self) -> asyncpg.Connection:
        t0 = time.perf_counter()
        # asyncpg.Pool.acquire() is itself an async context manager.
        self._ctx = self._monitor.pool.acquire(timeout=self._timeout)
        self._conn = await self._ctx.__aenter__()
        wait_ms = (time.perf_counter() - t0) * 1000
        # Store wait time so the next _sample() picks it up.
        # If multiple concurrent acquires race, we keep the largest — that's
        # the most interesting value from a monitoring perspective.
        if wait_ms > self._monitor._last_wait_ms:
            self._monitor._last_wait_ms = wait_ms
        # Record checkout start for this connection object.
        self._monitor._checkout_start[id(self._conn)] = time.perf_counter()
        return self._conn

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        if self._ctx is not None:
            await self._ctx.__aexit__(exc_type, exc_val, exc_tb)
        # _on_reset hook will fire after __aexit__ returns the conn to pool.
