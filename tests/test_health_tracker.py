"""Tests for manager/health_tracker.py -- heartbeat-based health tracking."""

import time

from manager.health_tracker import HealthTracker


class TestHeartbeat:
    def test_record_heartbeat_makes_worker_alive(self) -> None:
        ht = HealthTracker(timeout_seconds=5.0)
        ht.record_heartbeat("w1")
        assert ht.is_alive("w1") is True

    def test_unknown_worker_is_not_alive(self) -> None:
        ht = HealthTracker(timeout_seconds=5.0)
        assert ht.is_alive("w1") is False

    def test_worker_dies_after_timeout(self) -> None:
        ht = HealthTracker(timeout_seconds=0.1)
        ht.record_heartbeat("w1")
        time.sleep(0.15)
        assert ht.is_alive("w1") is False

    def test_heartbeat_refresh_keeps_alive(self) -> None:
        ht = HealthTracker(timeout_seconds=0.2)
        ht.record_heartbeat("w1")
        time.sleep(0.1)
        ht.record_heartbeat("w1")
        time.sleep(0.1)
        assert ht.is_alive("w1") is True


class TestWorkerLists:
    def test_get_alive_workers(self) -> None:
        ht = HealthTracker(timeout_seconds=5.0)
        ht.record_heartbeat("w1")
        ht.record_heartbeat("w2")
        alive = ht.get_alive_workers()
        assert set(alive) == {"w1", "w2"}

    def test_get_dead_workers(self) -> None:
        ht = HealthTracker(timeout_seconds=0.1)
        ht.record_heartbeat("w1")
        ht.record_heartbeat("w2")
        time.sleep(0.15)
        dead = ht.get_dead_workers()
        assert set(dead) == {"w1", "w2"}

    def test_mixed_alive_and_dead(self) -> None:
        ht = HealthTracker(timeout_seconds=0.1)
        ht.record_heartbeat("w1")
        time.sleep(0.15)
        ht.record_heartbeat("w2")
        assert "w1" in ht.get_dead_workers()
        assert "w2" in ht.get_alive_workers()

    def test_current_states(self) -> None:
        ht = HealthTracker(timeout_seconds=0.1)
        ht.record_heartbeat("w1")
        time.sleep(0.15)
        ht.record_heartbeat("w2")
        states = ht.current_states()
        assert states["w1"] == "dead"
        assert states["w2"] == "alive"


class TestRemoveWorker:
    def test_remove_worker(self) -> None:
        ht = HealthTracker(timeout_seconds=5.0)
        ht.record_heartbeat("w1")
        ht.remove_worker("w1")
        assert ht.is_alive("w1") is False
        assert "w1" not in ht.all_worker_ids()

    def test_remove_nonexistent_worker(self) -> None:
        ht = HealthTracker(timeout_seconds=5.0)
        ht.remove_worker("w1")  # should not raise


class TestLastHeartbeat:
    def test_last_heartbeat_returns_timestamp(self) -> None:
        ht = HealthTracker(timeout_seconds=5.0)
        before = time.time()
        ht.record_heartbeat("w1")
        after = time.time()
        ts = ht.last_heartbeat("w1")
        assert ts is not None
        assert before <= ts <= after

    def test_last_heartbeat_unknown_returns_none(self) -> None:
        ht = HealthTracker(timeout_seconds=5.0)
        assert ht.last_heartbeat("w1") is None
