"""Integration tests for the manager-worker system (Phase 1)."""

import socket
import time
import threading

import pytest

from manager.manager import Manager
from manager.slo_engine import SLOConfig
from worker.worker import Worker


def find_free_ports(n: int = 2) -> list[int]:
    """Find n free ports."""
    ports = []
    socks = []
    for _ in range(n):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.bind(("127.0.0.1", 0))
        ports.append(s.getsockname()[1])
        socks.append(s)
    for s in socks:
        s.close()
    return ports


class TestManagerWorkerBasic:
    def test_worker_registers_with_manager(self) -> None:
        tcp_port, udp_port = find_free_ports(2)
        mgr = Manager(tcp_port=tcp_port, udp_port=udp_port, heartbeat_timeout=5.0)
        mgr._slo_enabled = False
        mgr.start()

        w = Worker("w1", manager_tcp_port=tcp_port, manager_udp_port=udp_port)
        w.start()
        time.sleep(0.5)

        assert "w1" in mgr.health_tracker.get_alive_workers()

        w.stop()
        mgr.stop()

    def test_single_task_completes(self) -> None:
        tcp_port, udp_port = find_free_ports(2)
        mgr = Manager(tcp_port=tcp_port, udp_port=udp_port)
        mgr._slo_enabled = False
        mgr.start()

        w = Worker("w1", manager_tcp_port=tcp_port, manager_udp_port=udp_port)
        w.start()
        time.sleep(0.3)

        mgr.submit_task("t1", {"duration_ms": 50})

        deadline = time.time() + 10
        while not mgr.task_queue.all_done() and time.time() < deadline:
            time.sleep(0.1)

        assert mgr.task_queue.completed_count() == 1
        w.stop()
        mgr.stop()

    def test_multiple_tasks_complete(self) -> None:
        tcp_port, udp_port = find_free_ports(2)
        mgr = Manager(tcp_port=tcp_port, udp_port=udp_port)
        mgr._slo_enabled = False
        mgr.start()

        workers = []
        for i in range(2):
            w = Worker(f"w{i+1}", manager_tcp_port=tcp_port, manager_udp_port=udp_port)
            w.start()
            workers.append(w)
        time.sleep(0.3)

        for i in range(10):
            mgr.submit_task(f"t{i+1}", {"duration_ms": 30})

        deadline = time.time() + 15
        while not mgr.task_queue.all_done() and time.time() < deadline:
            time.sleep(0.1)

        assert mgr.task_queue.completed_count() == 10
        for w in workers:
            w.stop()
        mgr.stop()

    def test_task_dispatched_across_workers(self) -> None:
        tcp_port, udp_port = find_free_ports(2)
        mgr = Manager(tcp_port=tcp_port, udp_port=udp_port)
        mgr._slo_enabled = False
        mgr.start()

        workers = []
        for i in range(3):
            w = Worker(f"w{i+1}", manager_tcp_port=tcp_port, manager_udp_port=udp_port)
            w.start()
            workers.append(w)
        time.sleep(0.3)

        results_by_worker: dict[str, int] = {}

        def on_result(task_id: str, worker_id: str, status: str, latency_ms: float) -> None:
            results_by_worker[worker_id] = results_by_worker.get(worker_id, 0) + 1

        mgr.on_result.append(on_result)

        for i in range(12):
            mgr.submit_task(f"t{i+1}", {"duration_ms": 30})

        deadline = time.time() + 15
        while not mgr.task_queue.all_done() and time.time() < deadline:
            time.sleep(0.1)

        # At least 2 workers should have received tasks
        assert len(results_by_worker) >= 2
        for w in workers:
            w.stop()
        mgr.stop()


class TestFaultRecovery:
    def test_task_reclaimed_after_worker_death(self) -> None:
        tcp_port, udp_port = find_free_ports(2)
        mgr = Manager(
            tcp_port=tcp_port,
            udp_port=udp_port,
            heartbeat_timeout=1.5,
            health_check_interval=0.5,
        )
        mgr._slo_enabled = False
        mgr.start()

        w1 = Worker("w1", manager_tcp_port=tcp_port, manager_udp_port=udp_port)
        w2 = Worker("w2", manager_tcp_port=tcp_port, manager_udp_port=udp_port)
        w1.start()
        w2.start()
        time.sleep(0.3)

        for i in range(10):
            mgr.submit_task(f"t{i+1}", {"duration_ms": 200})

        time.sleep(0.5)
        # Kill w1
        w1.stop()

        deadline = time.time() + 20
        while not mgr.task_queue.all_done() and time.time() < deadline:
            time.sleep(0.2)

        stats = mgr.task_queue.get_stats()
        resolved = stats["completed"] + stats["failed"] + stats["dead_lettered"]
        assert resolved >= 10

        w2.stop()
        mgr.stop()

    def test_heartbeat_timeout_detects_dead_worker(self) -> None:
        tcp_port, udp_port = find_free_ports(2)
        mgr = Manager(
            tcp_port=tcp_port,
            udp_port=udp_port,
            heartbeat_timeout=1.0,
            health_check_interval=0.5,
        )
        mgr._slo_enabled = False
        mgr.start()

        w = Worker("w1", manager_tcp_port=tcp_port, manager_udp_port=udp_port)
        w.start()
        time.sleep(0.3)
        assert "w1" in mgr.health_tracker.get_alive_workers()

        w.stop()
        time.sleep(2.0)

        # After timeout, worker should be detected as dead and removed
        alive = mgr.health_tracker.get_alive_workers()
        assert "w1" not in alive

        mgr.stop()


class TestResultCallback:
    def test_on_result_callback_fires(self) -> None:
        tcp_port, udp_port = find_free_ports(2)
        mgr = Manager(tcp_port=tcp_port, udp_port=udp_port)
        mgr._slo_enabled = False
        mgr.start()

        w = Worker("w1", manager_tcp_port=tcp_port, manager_udp_port=udp_port)
        w.start()
        time.sleep(0.3)

        results: list[tuple] = []

        def on_result(task_id: str, worker_id: str, status: str, latency_ms: float) -> None:
            results.append((task_id, worker_id, status, latency_ms))

        mgr.on_result.append(on_result)

        mgr.submit_task("t1", {"duration_ms": 30})

        deadline = time.time() + 10
        while not mgr.task_queue.all_done() and time.time() < deadline:
            time.sleep(0.1)

        assert len(results) == 1
        assert results[0][0] == "t1"
        assert results[0][1] == "w1"
        assert results[0][2] == "success"
        assert results[0][3] > 0

        w.stop()
        mgr.stop()
