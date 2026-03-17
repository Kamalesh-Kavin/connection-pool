"""
metrics_store.py — Ring-buffer store for pool metric snapshots.

Design decisions:
- collections.deque(maxlen=300): automatically evicts the oldest entry when
  full, giving us a 5-minute sliding window at 1 sample/second with zero
  manual cleanup code.
- All public methods are synchronous. The FastAPI background task that calls
  record() runs inside an asyncio event loop, but deque operations are
  thread-safe for a single producer/consumer pair, so no lock is needed here.
- Percentiles are computed on-demand (not stored) because the window is small
  (≤300 items) and we only compute them when a client asks for /metrics.
- We keep raw wait_ms values in a separate sub-deque so percentile math only
  touches latency numbers, not the full snapshot dict.
"""

from __future__ import annotations

import statistics
from collections import deque
from dataclasses import dataclass, field
from typing import Sequence


# ---------------------------------------------------------------------------
# Data shape for a single recorded snapshot
# ---------------------------------------------------------------------------

@dataclass
class PoolSnapshot:
    """One point-in-time measurement of the pool's state."""
    timestamp: float          # time.time() — Unix epoch seconds
    pool_size: int            # total open connections (idle + in-use)
    idle: int                 # connections currently idle
    in_use: int               # connections currently checked out
    max_size: int             # configured maximum
    min_size: int             # configured minimum
    utilisation_pct: float    # in_use / max_size * 100
    wait_ms: float            # how long the last acquire() call waited (ms)
                              # 0.0 if no acquire happened this tick


# ---------------------------------------------------------------------------
# Percentile helper
# ---------------------------------------------------------------------------

def _percentile(data: Sequence[float], p: float) -> float:
    """
    Return the p-th percentile of data (0 < p ≤ 100).

    statistics.quantiles() wants n≥2 and returns (n-1) cut points, so we
    handle the edge cases ourselves.
    """
    if not data:
        return 0.0
    sorted_data = sorted(data)
    n = len(sorted_data)
    if n == 1:
        return sorted_data[0]

    # Map p (0–100) → index in sorted array using linear interpolation.
    # This matches the "nearest rank" method commonly used in monitoring tools.
    idx = (p / 100) * (n - 1)
    lower = int(idx)
    upper = min(lower + 1, n - 1)
    fraction = idx - lower
    return sorted_data[lower] * (1 - fraction) + sorted_data[upper] * fraction


# ---------------------------------------------------------------------------
# Main store
# ---------------------------------------------------------------------------

@dataclass
class MetricsStore:
    """
    Stores the last `maxlen` pool snapshots and computes derived statistics.

    Attributes:
        maxlen: size of the sliding window (default 300 → 5 min at 1 Hz)
    """
    maxlen: int = 300

    # The primary ring buffer — each entry is a full PoolSnapshot.
    _snapshots: deque[PoolSnapshot] = field(init=False)

    # Secondary ring buffer containing only wait_ms values.
    # Kept separate so percentile math doesn't need to unpack dicts.
    _wait_ms_window: deque[float] = field(init=False)

    def __post_init__(self) -> None:
        self._snapshots = deque(maxlen=self.maxlen)
        self._wait_ms_window = deque(maxlen=self.maxlen)

    # ------------------------------------------------------------------
    # Write path
    # ------------------------------------------------------------------

    def record(self, snapshot: PoolSnapshot) -> None:
        """Append a new snapshot to both ring buffers."""
        self._snapshots.append(snapshot)
        # Only track non-zero waits in the latency window so percentiles
        # aren't skewed by ticks where no acquire happened.
        if snapshot.wait_ms > 0:
            self._wait_ms_window.append(snapshot.wait_ms)

    # ------------------------------------------------------------------
    # Read path
    # ------------------------------------------------------------------

    def latest(self) -> PoolSnapshot | None:
        """Return the most-recent snapshot, or None if store is empty."""
        if not self._snapshots:
            return None
        return self._snapshots[-1]

    def history(self) -> list[PoolSnapshot]:
        """Return all snapshots in chronological order (oldest first)."""
        return list(self._snapshots)

    def wait_percentiles(self) -> dict[str, float]:
        """
        Compute p50 / p95 / p99 of acquire wait latency across the window.

        Returns zeros if no acquire events have been recorded yet.
        """
        data = list(self._wait_ms_window)
        return {
            "p50_ms": round(_percentile(data, 50), 3),
            "p95_ms": round(_percentile(data, 95), 3),
            "p99_ms": round(_percentile(data, 99), 3),
        }

    def summary(self) -> dict:
        """
        Return a single dict ready to be JSON-serialised for /metrics.

        Merges the latest snapshot with computed percentiles and window size.
        """
        snap = self.latest()
        percentiles = self.wait_percentiles()

        if snap is None:
            return {
                "status": "no_data",
                "window_size": 0,
                **percentiles,
            }

        return {
            "timestamp": snap.timestamp,
            "pool_size": snap.pool_size,
            "idle": snap.idle,
            "in_use": snap.in_use,
            "max_size": snap.max_size,
            "min_size": snap.min_size,
            "utilisation_pct": snap.utilisation_pct,
            "wait_ms": snap.wait_ms,
            "window_size": len(self._snapshots),
            **percentiles,
        }
