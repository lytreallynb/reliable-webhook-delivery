"""Rolling-window SLI collection for task outcomes.

Independently testable -- no manager dependency.
"""

import threading
import time
from collections import deque
from typing import Any


class SLICollector:
    """Collect rolling-window task outcomes and expose current SLIs.

    Maintains a time-windowed deque of task records and computes
    success rate, p99 latency, and per-worker latency summaries.
    """

    def __init__(self, window_seconds: int = 15) -> None:
        self._window = window_seconds
        self._records: deque[dict[str, Any]] = deque()
        self._lock = threading.Lock()

    def record_task(
        self,
        task_id: str,
        success: bool,
        latency_ms: float,
        worker_id: str | None = None,
    ) -> None:
        """Record one completed task result."""
        record = {
            "timestamp": time.time(),
            "task_id": task_id,
            "worker_id": worker_id,
            "success": success,
            "latency_ms": latency_ms,
        }
        with self._lock:
            self._evict()
            self._records.append(record)

    def success_rate(self) -> float:
        """Return success fraction in the current rolling window.

        Returns 1.0 if no samples exist (safe default to avoid false alarms).
        """
        with self._lock:
            self._evict()
            if not self._records:
                return 1.0
            successes = sum(1 for r in self._records if r["success"])
            return successes / len(self._records)

    def p99_latency_ms(self) -> float:
        """Return p99 latency in the current rolling window.

        Returns 0.0 if no samples exist.
        """
        with self._lock:
            self._evict()
            if not self._records:
                return 0.0
            latencies = sorted(r["latency_ms"] for r in self._records)
            idx = min(len(latencies) - 1, int(len(latencies) * 0.99))
            return latencies[idx]

    def task_count(self) -> int:
        """Return number of task outcomes currently in the rolling window."""
        with self._lock:
            self._evict()
            return len(self._records)

    def worker_latency_summary(self) -> dict[str, float]:
        """Return per-worker average latency for workers in the current window."""
        with self._lock:
            self._evict()
            totals: dict[str, list[float]] = {}
            for r in self._records:
                wid = r.get("worker_id")
                if wid is not None:
                    totals.setdefault(wid, []).append(r["latency_ms"])
            return {
                wid: sum(lats) / len(lats)
                for wid, lats in totals.items()
            }

    def get_recent_latencies(self, n: int | None = None) -> list[float]:
        """Return latencies from the rolling window, most recent last.

        If n is given, return only the last n.
        """
        with self._lock:
            self._evict()
            latencies = [r["latency_ms"] for r in self._records]
            if n is not None:
                return latencies[-n:]
            return latencies

    def _evict(self) -> None:
        """Remove records older than the rolling window. Must hold lock."""
        cutoff = time.time() - self._window
        while self._records and self._records[0]["timestamp"] < cutoff:
            self._records.popleft()
