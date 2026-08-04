"""Recovery and SLO integration tests for the webhook workload."""

import socket
import time
from pathlib import Path
from typing import Callable

from delivery.endpoint_registry import EndpointConfig, EndpointRegistry
from delivery.receiver import LocalReceiverServer, ReceiptStore
from manager.manager import Manager
from manager.slo_engine import SLOConfig
from worker.worker import Worker


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def wait_until(predicate: Callable[[], bool], timeout: float = 8.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("Condition did not become true before the deadline")


def make_registry(port: int, timeout_ms: int = 500) -> EndpointRegistry:
    return EndpointRegistry(
        [
            EndpointConfig(
                "sink",
                f"http://127.0.0.1:{port}/webhook",
                timeout_ms=timeout_ms,
            )
        ]
    )


def test_worker_death_before_send_reclaims_delivery() -> None:
    receiver_port = free_port()
    tcp_port = free_port()
    udp_port = free_port()
    store = ReceiptStore()
    receiver = LocalReceiverServer(receiver_port, store)
    registry = make_registry(receiver_port)
    manager = Manager(
        tcp_port=tcp_port,
        udp_port=udp_port,
        heartbeat_timeout=0.3,
        health_check_interval=0.1,
        dispatch_interval=0.01,
        endpoint_registry=registry,
        retry_delays=(0.0, 0.0),
    )
    manager._slo_enabled = False
    w1 = Worker(
        "w1",
        manager_tcp_port=tcp_port,
        manager_udp_port=udp_port,
        heartbeat_interval=0.05,
        endpoint_registry=registry,
    )
    w2 = Worker(
        "w2",
        manager_tcp_port=tcp_port,
        manager_udp_port=udp_port,
        heartbeat_interval=0.05,
        endpoint_registry=registry,
    )
    receiver.start()
    manager.start()
    try:
        w1.start()
        wait_until(lambda: manager.health_tracker.is_alive("w1"))
        w1.degrade(factor=10.0)
        delivery, _ = manager.submit_delivery(
            "evt-worker-death", "invoice.paid", "sink", {"invoice_id": "inv-1"}
        )
        wait_until(
            lambda: manager.task_queue.get_task(delivery["delivery_id"])["status"]
            == "assigned"
        )
        assert manager.task_queue.get_task(delivery["delivery_id"])["worker_id"] == "w1"
        w1.stop()
        w2.start()
        wait_until(
            lambda: (
                manager.delivery_repository.get(delivery["delivery_id"])["status"]
                == "delivered"
            ),
            timeout=6.0,
        )
        attempts = manager.delivery_repository.attempts(delivery["delivery_id"])
        task = manager.task_queue.get_task(delivery["delivery_id"])
        assert task["retries"] == 1
        assert [attempt["worker_id"] for attempt in attempts] == ["w2"]
        assert store.side_effect_count() == 1
    finally:
        w1.stop()
        w2.stop()
        manager.stop()
        receiver.stop()


def test_pending_delivery_survives_manager_restart(tmp_path: Path) -> None:
    receiver_port = free_port()
    store = ReceiptStore()
    receiver = LocalReceiverServer(receiver_port, store)
    registry = make_registry(receiver_port)
    database = str(tmp_path / "restart.sqlite")
    first = Manager(db_path=database, endpoint_registry=registry)
    delivery, _ = first.submit_delivery(
        "evt-restart", "invoice.paid", "sink", {"invoice_id": "inv-restart"}
    )
    assert first.task_queue.pending_count() == 1
    first.stop()

    tcp_port = free_port()
    udp_port = free_port()
    restarted = Manager(
        tcp_port=tcp_port,
        udp_port=udp_port,
        db_path=database,
        endpoint_registry=registry,
        retry_delays=(0.0,),
    )
    restarted._slo_enabled = False
    worker = Worker(
        "w-restart",
        manager_tcp_port=tcp_port,
        manager_udp_port=udp_port,
        endpoint_registry=registry,
    )
    receiver.start()
    restarted.start()
    try:
        worker.start()
        wait_until(
            lambda: (
                restarted.delivery_repository.get(delivery["delivery_id"])["status"]
                == "delivered"
            )
        )
        assert restarted.task_queue.get_task(delivery["delivery_id"])["status"] == "completed"
        assert store.side_effect_count() == 1
    finally:
        worker.stop()
        restarted.stop()
        receiver.stop()


def test_slow_webhook_worker_is_drained_from_new_deliveries() -> None:
    receiver_port = free_port()
    tcp_port = free_port()
    udp_port = free_port()
    store = ReceiptStore()
    receiver = LocalReceiverServer(receiver_port, store)
    registry = make_registry(receiver_port)
    slo = SLOConfig(
        success_rate_target=0.9,
        p99_latency_target_ms=150.0,
        evaluation_interval_seconds=0.05,
        worker_latency_multiplier_for_drain=2.0,
        min_samples_for_action=4,
    )
    manager = Manager(
        tcp_port=tcp_port,
        udp_port=udp_port,
        dispatch_interval=0.01,
        endpoint_registry=registry,
        retry_delays=(0.0,),
        slo_config=slo,
    )
    workers = [
        Worker(
            worker_id,
            manager_tcp_port=tcp_port,
            manager_udp_port=udp_port,
            heartbeat_interval=0.05,
            endpoint_registry=registry,
        )
        for worker_id in ("w1", "w2")
    ]
    receiver.start()
    manager.start()
    try:
        for worker in workers:
            worker.start()
        wait_until(lambda: len(manager.health_tracker.get_alive_workers()) == 2)
        workers[1].degrade(factor=3.0)
        initial_ids = []
        for index in range(12):
            delivery, _ = manager.submit_delivery(
                f"evt-slow-{index}",
                "invoice.paid",
                "sink",
                {"invoice_id": f"inv-{index}"},
            )
            initial_ids.append(delivery["delivery_id"])
        wait_until(lambda: "w2" in manager.remediation.drained_workers, timeout=8.0)
        wait_until(
            lambda: all(
                manager.delivery_repository.get(delivery_id)["status"] == "delivered"
                for delivery_id in initial_ids
            ),
            timeout=10.0,
        )

        after_drain_ids = []
        for index in range(6):
            delivery, _ = manager.submit_delivery(
                f"evt-after-drain-{index}",
                "invoice.paid",
                "sink",
                {"invoice_id": f"inv-after-{index}"},
            )
            after_drain_ids.append(delivery["delivery_id"])
        wait_until(
            lambda: all(
                manager.delivery_repository.get(delivery_id)["status"] == "delivered"
                for delivery_id in after_drain_ids
            ),
            timeout=10.0,
        )
        post_drain_workers = {
            manager.delivery_repository.attempts(delivery_id)[0]["worker_id"]
            for delivery_id in after_drain_ids
        }
        assert post_drain_workers == {"w1"}
        assert any(
            action["action"] == "drain_worker:w2"
            for action in manager.remediation.get_action_log()
        )
    finally:
        for worker in workers:
            worker.stop()
        manager.stop()
        receiver.stop()
