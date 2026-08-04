"""Heartbeat-based worker health tracking."""

import threading
import time


class HealthTracker:
    """Track worker liveness via heartbeat timestamps.

    Workers that have not sent a heartbeat within timeout_seconds
    are considered dead.
    """

    def __init__(self, timeout_seconds: float = 5.0) -> None:
        self._timeout = timeout_seconds
        self._heartbeats: dict[str, float] = {}
        self._lock = threading.Lock()

    def record_heartbeat(self, worker_id: str) -> None:
        """Record a heartbeat from a worker."""
        with self._lock:
            self._heartbeats[worker_id] = time.time()

    def is_alive(self, worker_id: str) -> bool:
        """Check if a worker is alive."""
        with self._lock:
            last = self._heartbeats.get(worker_id)
            if last is None:
                return False
            return (time.time() - last) < self._timeout

    def get_alive_workers(self) -> list[str]:
        """Return list of worker IDs that are alive."""
        now = time.time()
        with self._lock:
            return [
                wid for wid, ts in self._heartbeats.items()
                if (now - ts) < self._timeout
            ]

    def get_dead_workers(self) -> list[str]:
        """Return list of worker IDs that have timed out."""
        now = time.time()
        with self._lock:
            return [
                wid for wid, ts in self._heartbeats.items()
                if (now - ts) >= self._timeout
            ]

    def current_states(self) -> dict[str, str]:
        """Return worker_id -> 'alive' | 'dead' mapping."""
        now = time.time()
        with self._lock:
            return {
                wid: "alive" if (now - ts) < self._timeout else "dead"
                for wid, ts in self._heartbeats.items()
            }

    def remove_worker(self, worker_id: str) -> None:
        """Remove a worker from tracking."""
        with self._lock:
            self._heartbeats.pop(worker_id, None)

    def all_worker_ids(self) -> list[str]:
        """Return all tracked worker IDs."""
        with self._lock:
            return list(self._heartbeats.keys())

    def last_heartbeat(self, worker_id: str) -> float | None:
        """Return timestamp of last heartbeat, or None."""
        with self._lock:
            return self._heartbeats.get(worker_id)
