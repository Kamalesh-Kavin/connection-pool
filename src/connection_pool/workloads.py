"""
workloads.py — Background asyncio tasks that exercise the pool in interesting ways.

Each workload is designed to demonstrate a specific pool behaviour:

  burst       — Fire N concurrent slow queries simultaneously. If N > max_size,
                the pool exhausts and callers queue (or timeout). Great for
                watching utilisation spike to 100% on the dashboard.

  slow_query  — Hold one connection for `duration` seconds by running
                pg_sleep(). Shows how a long-running query blocks other
                callers waiting for that slot.

  leak        — Acquire a connection and deliberately never release it (no
                async-with, no explicit return). After `max_size` leaks the
                pool is fully exhausted. Demonstrates why resource management
                (async with) matters.

  stop        — Cancel all running workload tasks and clean up.

Design:
  All workload coroutines are wrapped in asyncio.Task objects and stored in
  _running_tasks. This means:
    1. They run concurrently in the event loop without blocking the HTTP server.
    2. POST /workload/stop can cancel them all at once.
    3. The dashboard can show how many workload tasks are currently running.

  Each task catches asyncio.CancelledError gracefully so connections are
  returned before the task exits (important for pool health).
"""

from __future__ import annotations

import asyncio
import logging

from connection_pool.pool_monitor import InstrumentedPool

logger = logging.getLogger(__name__)


class WorkloadRunner:
    """
    Manages background workload tasks.

    Inject the InstrumentedPool so workloads use the same pool (and therefore
    show up in the live metrics).
    """

    def __init__(self, monitor: InstrumentedPool) -> None:
        self._monitor = monitor
        # Set of currently running asyncio.Task objects.
        # Using a set lets us add/remove in O(1) and iterate to cancel all.
        self._running_tasks: set[asyncio.Task] = set()

    # ------------------------------------------------------------------
    # Public workload launchers (return immediately, work runs in background)
    # ------------------------------------------------------------------

    def burst(self, concurrency: int = 10, duration: float = 3.0) -> int:
        """
        Fire `concurrency` concurrent connections, each holding for `duration`
        seconds. Returns the number of tasks started.

        If concurrency > max_size, excess tasks will block waiting for a
        free slot. Set a short timeout to see TimeoutError behaviour.
        """
        for i in range(concurrency):
            task = asyncio.create_task(
                self._hold_connection(duration=duration, name=f"burst-{i}"),
                name=f"burst-{i}",
            )
            self._track(task)
        logger.info("burst: started %d tasks (duration=%.1fs)", concurrency, duration)
        return concurrency

    def slow_query(self, duration: float = 10.0) -> int:
        """
        Hold ONE connection for `duration` seconds using pg_sleep().
        Returns 1 (the number of tasks started).
        """
        task = asyncio.create_task(
            self._hold_connection(duration=duration, name="slow-query"),
            name="slow-query",
        )
        self._track(task)
        logger.info("slow_query: started 1 task (duration=%.1fs)", duration)
        return 1

    def leak(self, count: int = 1) -> int:
        """
        Acquire `count` connections and never release them. The connection
        object goes out of scope without being returned to the pool, which
        drains pool capacity over repeated calls.

        In asyncpg, connections are NOT automatically returned when the
        object is GC'd — you must explicitly call pool.release() or use
        async-with. This workload demonstrates that gap.

        Returns the number of leak tasks started.
        """
        for i in range(count):
            task = asyncio.create_task(
                self._leak_connection(name=f"leak-{i}"),
                name=f"leak-{i}",
            )
            self._track(task)
        logger.info("leak: started %d leak task(s)", count)
        return count

    async def stop(self) -> int:
        """
        Cancel all running workload tasks and wait for them to finish.
        Returns the number of tasks that were cancelled.
        """
        tasks = list(self._running_tasks)
        count = len(tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            # Wait for all cancellations to propagate. suppress
            # CancelledError since that's exactly what we expect.
            await asyncio.gather(*tasks, return_exceptions=True)
        self._running_tasks.clear()
        logger.info("stop: cancelled %d task(s)", count)
        return count

    @property
    def active_count(self) -> int:
        """Number of currently running workload tasks."""
        # Prune completed tasks before counting.
        self._running_tasks = {t for t in self._running_tasks if not t.done()}
        return len(self._running_tasks)

    # ------------------------------------------------------------------
    # Internal coroutines
    # ------------------------------------------------------------------

    async def _hold_connection(self, duration: float, name: str) -> None:
        """
        Acquire one connection, run pg_sleep(duration) on it, then release.
        Handles CancelledError by letting the async-with exit cleanly.
        """
        try:
            # Timeout slightly longer than duration so normal cases complete;
            # but if the pool is exhausted, we get TimeoutError quickly.
            async with self._monitor.acquire(timeout=duration + 5) as conn:
                logger.debug("%s: holding connection for %.1fs", name, duration)
                try:
                    await conn.execute(f"SELECT pg_sleep({duration})")
                except asyncio.CancelledError:
                    # CancelledError during the query: let asyncpg clean up
                    # the connection state, then re-raise so the task exits.
                    raise
        except asyncio.TimeoutError:
            logger.warning("%s: timed out waiting for a connection (pool exhausted?)", name)
        except asyncio.CancelledError:
            logger.debug("%s: cancelled", name)
            raise  # important: re-raise so asyncio marks the task as cancelled
        except Exception as exc:
            logger.error("%s: unexpected error: %s", name, exc)

    async def _leak_connection(self, name: str) -> None:
        """
        Deliberately acquire a connection without releasing it, then sleep
        forever (or until cancelled). When cancelled the conn is NOT returned
        because we don't use async-with — that's the whole point of the demo.
        """
        try:
            # Acquire raw, bypassing async-with so we never call release().
            conn = await self._monitor.pool.acquire(timeout=5)
            logger.warning(
                "%s: connection acquired and LEAKED (id=%d). "
                "Pool capacity reduced by 1.",
                name, id(conn),
            )
            # Sleep forever, holding the connection hostage.
            await asyncio.sleep(float("inf"))
        except asyncio.TimeoutError:
            logger.warning("%s: could not acquire — pool already exhausted", name)
        except asyncio.CancelledError:
            # NOTE: We intentionally do NOT release `conn` here to show what
            # a real leak looks like. In production code you must ALWAYS
            # release in a finally block or use async-with.
            logger.debug("%s: leak task cancelled (connection NOT returned)", name)
            raise

    # ------------------------------------------------------------------
    # Task lifecycle helper
    # ------------------------------------------------------------------

    def _track(self, task: asyncio.Task) -> None:
        """Add a task to the running set and auto-remove when done."""
        self._running_tasks.add(task)
        task.add_done_callback(self._running_tasks.discard)
