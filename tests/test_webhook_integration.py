"""End-to-end webhook workload tests over real localhost HTTP and TCP."""

import socket
import time

from delivery.endpoint_registry import EndpointConfig, EndpointRegistry
from delivery.receiver import LocalReceiverServer, ReceiptStore
from manager.manager import Manager
from worker.worker import Worker


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def wait_for_terminal(manager: Manager, delivery_id: str, timeout: float = 8.0) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        delivery = manager.delivery_repository.get(delivery_id)
        if delivery and delivery["status"] in {"delivered", "dead_lettered"}:
            return delivery
        time.sleep(0.05)
    raise AssertionError("Delivery did not reach a terminal state")


def run_failure_scenario(
    actions: list[str],
    retry_delays: tuple[float, ...],
    *,
    timeout_ms: int = 750,
) -> tuple[dict, list[dict], dict[str, int], int, int]:
    """Run one deterministic downstream plan and return persisted evidence."""
    receiver_port = free_port()
    tcp_port = free_port()
    udp_port = free_port()
    event_id = "evt-failure-plan"
    store = ReceiptStore()
    store.set_failure_plan(event_id, actions)
    receiver = LocalReceiverServer(receiver_port, store)
    registry = EndpointRegistry(
        [
            EndpointConfig(
                "sink",
                f"http://127.0.0.1:{receiver_port}/webhook",
                timeout_ms=timeout_ms,
            )
        ]
    )
    manager = Manager(
        tcp_port=tcp_port,
        udp_port=udp_port,
        endpoint_registry=registry,
        retry_delays=retry_delays,
    )
    manager._slo_enabled = False
    worker = Worker(
        "w1",
        manager_tcp_port=tcp_port,
        manager_udp_port=udp_port,
        endpoint_registry=registry,
    )
    receiver.start()
    manager.start()
    try:
        worker.start()
        time.sleep(0.2)
        delivery, _ = manager.submit_delivery(
            event_id, "invoice.paid", "sink", {"invoice_id": "inv-failure"}
        )
        terminal = wait_for_terminal(manager, delivery["delivery_id"])
        attempts = manager.delivery_repository.attempts(delivery["delivery_id"])
        summary = manager.delivery_repository.summary()
        calls = store.call_count(event_id)
        side_effects = store.side_effect_count()
        return terminal, attempts, summary, calls, side_effects
    finally:
        worker.stop()
        manager.stop()
        receiver.stop()


def test_baseline_delivery_reaches_registered_receiver() -> None:
    receiver_port = free_port()
    tcp_port = free_port()
    udp_port = free_port()
    store = ReceiptStore()
    receiver = LocalReceiverServer(receiver_port, store)
    receiver.start()
    registry = EndpointRegistry(
        [EndpointConfig("sink", f"http://127.0.0.1:{receiver_port}/webhook")]
    )
    manager = Manager(
        tcp_port=tcp_port,
        udp_port=udp_port,
        endpoint_registry=registry,
        retry_delays=(0.0,),
    )
    manager._slo_enabled = False
    manager.start()
    worker = Worker(
        "w1",
        manager_tcp_port=tcp_port,
        manager_udp_port=udp_port,
        endpoint_registry=registry,
    )
    worker.start()
    time.sleep(0.2)
    delivery, _ = manager.submit_delivery(
        "evt-e2e-1", "invoice.paid", "sink", {"invoice_id": "inv-1"}
    )
    terminal = wait_for_terminal(manager, delivery["delivery_id"])
    attempts = manager.delivery_repository.attempts(delivery["delivery_id"])
    assert terminal["status"] == "delivered"
    assert len(attempts) == 1
    assert attempts[0]["outcome"] == "success"
    assert store.side_effect_count() == 1
    worker.stop()
    manager.stop()
    receiver.stop()


def test_transient_500_retries_then_delivers() -> None:
    terminal, attempts, _, calls, side_effects = run_failure_scenario(
        ["http_500", "http_500"], (0.0, 0.0, 0.0)
    )
    assert terminal["status"] == "delivered"
    assert [attempt["http_status"] for attempt in attempts] == [500, 500, 200]
    assert [attempt["outcome"] for attempt in attempts] == [
        "retryable_failure",
        "retryable_failure",
        "success",
    ]
    assert calls == 3
    assert side_effects == 1


def test_downstream_429_retries_under_bounded_policy() -> None:
    terminal, attempts, _, _, side_effects = run_failure_scenario(
        ["http_429"], (0.0, 0.0)
    )
    assert terminal["status"] == "delivered"
    assert [attempt["http_status"] for attempt in attempts] == [429, 200]
    assert attempts[0]["error_class"] == "downstream_pressure"
    assert side_effects == 1


def test_permanent_422_dead_letters_without_retry() -> None:
    terminal, attempts, _, calls, side_effects = run_failure_scenario(
        ["http_422"], (0.0, 0.0, 0.0)
    )
    assert terminal["status"] == "dead_lettered"
    assert len(attempts) == 1
    assert attempts[0]["http_status"] == 422
    assert attempts[0]["outcome"] == "permanent_failure"
    assert calls == 1
    assert side_effects == 0


def test_retryable_failures_exhaust_to_dead_letter() -> None:
    terminal, attempts, _, calls, side_effects = run_failure_scenario(
        ["http_500", "http_500", "http_500"], (0.0, 0.0)
    )
    assert terminal["status"] == "dead_lettered"
    assert len(attempts) == 3
    assert all(attempt["outcome"] == "retryable_failure" for attempt in attempts)
    assert calls == 3
    assert side_effects == 0


def test_commit_before_ack_loss_retries_without_duplicate_side_effect() -> None:
    terminal, attempts, summary, calls, side_effects = run_failure_scenario(
        ["commit_timeout"], (0.0,), timeout_ms=100
    )
    assert terminal["status"] == "delivered"
    assert len(attempts) == 2
    assert attempts[0]["outcome"] == "retryable_failure"
    assert attempts[0]["error_class"] == "ReadTimeout"
    assert attempts[1]["outcome"] == "success"
    assert attempts[1]["receiver_duplicate"] == 1
    assert calls == 2
    assert summary["duplicate_attempts"] == 1
    assert summary["duplicate_effects"] == 0
    assert side_effects == 1
