"""Reproducible local benchmark for the webhook delivery workload."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import platform
import re
import socket
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from delivery.endpoint_registry import EndpointConfig, EndpointRegistry
from delivery.receiver import LocalReceiverServer, ReceiptStore
from manager.manager import Manager
from manager.slo_engine import SLOConfig
from worker.worker import Worker

SCENARIOS = (
    "baseline",
    "transient_500",
    "rate_limit_429",
    "permanent_422",
    "commit_before_ack_loss",
    "worker_death",
    "manager_restart",
    "slow_worker",
)


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def wait_until(predicate: Callable[[], bool], timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise RuntimeError("Scenario condition did not complete before its deadline")


def percentile(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, math.ceil(len(ordered) * fraction) - 1)
    return round(ordered[index], 2)


def make_registry(receiver_port: int, timeout_ms: int = 500) -> EndpointRegistry:
    return EndpointRegistry(
        [
            EndpointConfig(
                "sink",
                f"http://127.0.0.1:{receiver_port}/webhook",
                timeout_ms=timeout_ms,
            )
        ]
    )


@dataclass
class LocalSystem:
    store: ReceiptStore
    receiver: LocalReceiverServer
    registry: EndpointRegistry
    manager: Manager
    workers: list[Worker]

    def close(self) -> None:
        for worker in self.workers:
            worker.stop()
        self.manager.stop()
        self.receiver.stop()


def start_system(
    worker_ids: tuple[str, ...] = ("w1",),
    *,
    store: ReceiptStore | None = None,
    retry_delays: tuple[float, ...] = (0.0, 0.0, 0.0),
    endpoint_timeout_ms: int = 500,
    slo_config: SLOConfig | None = None,
    heartbeat_timeout: float = 1.0,
    health_check_interval: float = 0.2,
    db_path: str = ":memory:",
) -> LocalSystem:
    receiver_port = free_port()
    tcp_port = free_port()
    udp_port = free_port()
    receipt_store = store or ReceiptStore()
    receiver = LocalReceiverServer(receiver_port, receipt_store)
    registry = make_registry(receiver_port, endpoint_timeout_ms)
    manager = Manager(
        tcp_port=tcp_port,
        udp_port=udp_port,
        heartbeat_timeout=heartbeat_timeout,
        health_check_interval=health_check_interval,
        dispatch_interval=0.01,
        db_path=db_path,
        endpoint_registry=registry,
        retry_delays=retry_delays,
        slo_config=slo_config,
    )
    if slo_config is None:
        manager._slo_enabled = False
    workers = [
        Worker(
            worker_id,
            manager_tcp_port=tcp_port,
            manager_udp_port=udp_port,
            heartbeat_interval=0.05,
            endpoint_registry=registry,
        )
        for worker_id in worker_ids
    ]
    receiver.start()
    manager.start()
    for worker in workers:
        worker.start()
    wait_until(
        lambda: len(manager.health_tracker.get_alive_workers()) == len(workers)
    )
    return LocalSystem(receipt_store, receiver, registry, manager, workers)


def submit_events(
    system: LocalSystem, prefix: str, count: int
) -> list[str]:
    delivery_ids = []
    for index in range(count):
        delivery, _ = system.manager.submit_delivery(
            event_id=f"{prefix}-{index}",
            event_type="invoice.paid",
            endpoint_key="sink",
            payload={"invoice_id": f"inv-{prefix}-{index}"},
        )
        delivery_ids.append(delivery["delivery_id"])
    return delivery_ids


def wait_for_deliveries(
    manager: Manager, delivery_ids: list[str], timeout: float = 12.0
) -> None:
    wait_until(
        lambda: all(
            manager.delivery_repository.get(delivery_id)["status"]
            in {"delivered", "dead_lettered"}
            for delivery_id in delivery_ids
        ),
        timeout=timeout,
    )


def scenario_metrics(
    name: str,
    system: LocalSystem,
    started_at: float,
    *,
    timeline: list[dict[str, Any]],
) -> dict[str, Any]:
    deliveries = system.manager.delivery_repository.list_all()
    attempts = system.manager.delivery_repository.all_attempts()
    summary = system.manager.delivery_repository.summary()
    delivery_latencies = [
        (delivery["updated_at"] - delivery["created_at"]) * 1000.0
        for delivery in deliveries
        if delivery["status"] in {"delivered", "dead_lettered"}
    ]
    retried = sum(1 for delivery in deliveries if delivery["attempts"] > 1)
    return {
        "scenario": name,
        "duration_ms": round((time.time() - started_at) * 1000.0, 2),
        "events_submitted": len(deliveries),
        "events_delivered": summary.get("delivered", 0),
        "events_retried": retried,
        "events_dead_lettered": summary.get("dead_lettered", 0),
        "http_attempts": len(attempts),
        "logical_side_effects": system.store.side_effect_count(),
        "duplicate_attempts": summary.get("duplicate_attempts", 0),
        "duplicate_effects": summary.get("duplicate_effects", 0),
        "delivery_latency_ms": {
            "p50": percentile(delivery_latencies, 0.50),
            "p95": percentile(delivery_latencies, 0.95),
            "p99": percentile(delivery_latencies, 0.99),
        },
        "attempt_history": [
            {
                "attempt": attempt["attempt"],
                "worker_id": attempt["worker_id"],
                "outcome": attempt["outcome"],
                "http_status": attempt["http_status"],
                "error_class": attempt["error_class"],
                "latency_ms": round(attempt["latency_ms"], 2),
                "receiver_duplicate": bool(attempt["receiver_duplicate"]),
            }
            for attempt in attempts
        ],
        "timeline": timeline,
    }


def run_baseline() -> dict[str, Any]:
    started = time.time()
    timeline = [{"timestamp": started, "event": "scenario_started"}]
    system = start_system(("w1", "w2"))
    try:
        delivery_ids = submit_events(system, "baseline", 20)
        wait_for_deliveries(system.manager, delivery_ids)
        result = scenario_metrics("baseline", system, started, timeline=timeline)
        result["throughput_events_per_second"] = round(
            result["events_delivered"] / max(result["duration_ms"] / 1000.0, 0.001),
            2,
        )
        result["passed"] = (
            result["events_delivered"] == 20
            and result["http_attempts"] == 20
            and result["logical_side_effects"] == 20
        )
        timeline.append({"timestamp": time.time(), "event": "scenario_completed"})
        return result
    finally:
        system.close()


def run_downstream_plan(
    name: str,
    actions: list[str],
    retry_delays: tuple[float, ...],
    expected_status: str,
    *,
    endpoint_timeout_ms: int = 500,
) -> dict[str, Any]:
    started = time.time()
    event_id = f"evt-{name}"
    store = ReceiptStore()
    store.set_failure_plan(event_id, actions)
    timeline = [
        {"timestamp": started, "event": "failure_plan_configured", "actions": actions}
    ]
    system = start_system(
        store=store,
        retry_delays=retry_delays,
        endpoint_timeout_ms=endpoint_timeout_ms,
    )
    try:
        delivery, _ = system.manager.submit_delivery(
            event_id,
            "invoice.paid",
            "sink",
            {"invoice_id": f"inv-{name}"},
        )
        wait_for_deliveries(system.manager, [delivery["delivery_id"]])
        terminal = system.manager.delivery_repository.get(delivery["delivery_id"])
        timeline.append(
            {
                "timestamp": time.time(),
                "event": "terminal_state_reached",
                "status": terminal["status"],
            }
        )
        result = scenario_metrics(name, system, started, timeline=timeline)
        result["passed"] = terminal["status"] == expected_status
        return result
    finally:
        system.close()


def run_transient_500() -> dict[str, Any]:
    result = run_downstream_plan(
        "transient_500",
        ["http_500", "http_500"],
        (0.05, 0.10, 0.20),
        "delivered",
    )
    result["passed"] = result["passed"] and result["http_attempts"] == 3
    return result


def run_rate_limit_429() -> dict[str, Any]:
    result = run_downstream_plan(
        "rate_limit_429", ["http_429"], (0.05, 0.10), "delivered"
    )
    result["passed"] = result["passed"] and result["http_attempts"] == 2
    return result


def run_permanent_422() -> dict[str, Any]:
    result = run_downstream_plan(
        "permanent_422", ["http_422"], (0.05, 0.10, 0.20), "dead_lettered"
    )
    result["passed"] = result["passed"] and result["http_attempts"] == 1
    return result


def run_commit_before_ack_loss() -> dict[str, Any]:
    result = run_downstream_plan(
        "commit_before_ack_loss",
        ["commit_timeout"],
        (0.05,),
        "delivered",
        endpoint_timeout_ms=100,
    )
    result["passed"] = (
        result["passed"]
        and result["http_attempts"] == 2
        and result["duplicate_attempts"] == 1
        and result["duplicate_effects"] == 0
        and result["logical_side_effects"] == 1
    )
    return result


def run_worker_death() -> dict[str, Any]:
    started = time.time()
    timeline = [{"timestamp": started, "event": "scenario_started"}]
    system = start_system(
        ("w1",), heartbeat_timeout=0.3, health_check_interval=0.1
    )
    try:
        system.workers[0].degrade(factor=10.0)
        delivery_ids = submit_events(system, "worker-death", 1)
        delivery_id = delivery_ids[0]
        wait_until(
            lambda: system.manager.task_queue.get_task(delivery_id)["status"]
            == "assigned"
        )
        injected_at = time.time()
        system.workers[0].stop()
        timeline.append(
            {
                "timestamp": injected_at,
                "event": "worker_stopped_before_send",
                "worker_id": "w1",
            }
        )
        replacement = Worker(
            "w2",
            manager_tcp_port=system.manager.tcp_port,
            manager_udp_port=system.manager.udp_port,
            heartbeat_interval=0.05,
            endpoint_registry=system.registry,
        )
        replacement.start()
        system.workers.append(replacement)
        wait_for_deliveries(system.manager, delivery_ids, timeout=8.0)
        recovered_at = time.time()
        timeline.append(
            {
                "timestamp": recovered_at,
                "event": "reclaimed_delivery_completed",
                "worker_id": "w2",
            }
        )
        result = scenario_metrics("worker_death", system, started, timeline=timeline)
        task = system.manager.task_queue.get_task(delivery_id)
        result.update(
            {
                "reclaimed_task_count": task["retries"],
                "lost_task_count": result["events_submitted"]
                - result["events_delivered"]
                - result["events_dead_lettered"],
                "recovery_time_ms": round((recovered_at - injected_at) * 1000.0, 2),
            }
        )
        result["events_retried"] = task["retries"]
        result["passed"] = (
            result["events_delivered"] == 1
            and result["reclaimed_task_count"] == 1
            and result["lost_task_count"] == 0
            and result["logical_side_effects"] == 1
        )
        return result
    finally:
        system.close()


def run_manager_restart() -> dict[str, Any]:
    started = time.time()
    timeline = [{"timestamp": started, "event": "scenario_started"}]
    store = ReceiptStore()
    receiver_port = free_port()
    receiver = LocalReceiverServer(receiver_port, store)
    registry = make_registry(receiver_port)
    with tempfile.TemporaryDirectory(prefix="webhook-restart-") as temp_dir:
        database = str(Path(temp_dir) / "delivery.sqlite")
        first = Manager(db_path=database, endpoint_registry=registry)
        delivery, _ = first.submit_delivery(
            "evt-manager-restart",
            "invoice.paid",
            "sink",
            {"invoice_id": "inv-manager-restart"},
        )
        first.stop()
        restart_started = time.time()
        timeline.append(
            {"timestamp": restart_started, "event": "manager_restarted"}
        )
        tcp_port = free_port()
        udp_port = free_port()
        restarted = Manager(
            tcp_port=tcp_port,
            udp_port=udp_port,
            db_path=database,
            endpoint_registry=registry,
            retry_delays=(0.05,),
        )
        restarted._slo_enabled = False
        worker = Worker(
            "w-restart",
            manager_tcp_port=tcp_port,
            manager_udp_port=udp_port,
            heartbeat_interval=0.05,
            endpoint_registry=registry,
        )
        system = LocalSystem(store, receiver, registry, restarted, [worker])
        receiver.start()
        restarted.start()
        try:
            worker.start()
            wait_for_deliveries(restarted, [delivery["delivery_id"]])
            completed_at = time.time()
            timeline.append(
                {"timestamp": completed_at, "event": "persisted_delivery_completed"}
            )
            result = scenario_metrics(
                "manager_restart", system, started, timeline=timeline
            )
            result["restart_recovery_count"] = result["events_delivered"]
            result["restart_recovery_time_ms"] = round(
                (completed_at - restart_started) * 1000.0, 2
            )
            result["passed"] = (
                result["restart_recovery_count"] == 1
                and result["logical_side_effects"] == 1
            )
            return result
        finally:
            system.close()


def run_slow_worker() -> dict[str, Any]:
    started = time.time()
    slo = SLOConfig(
        success_rate_target=0.9,
        p99_latency_target_ms=150.0,
        evaluation_interval_seconds=0.05,
        worker_latency_multiplier_for_drain=2.0,
        min_samples_for_action=4,
    )
    timeline = [{"timestamp": started, "event": "scenario_started"}]
    system = start_system(("w1", "w2"), slo_config=slo)
    try:
        injected_at = time.time()
        system.workers[1].degrade(factor=3.0)
        timeline.append(
            {
                "timestamp": injected_at,
                "event": "worker_degraded",
                "worker_id": "w2",
                "factor": 3.0,
            }
        )
        initial_ids = submit_events(system, "slow-before", 12)
        wait_until(
            lambda: "w2" in system.manager.remediation.drained_workers,
            timeout=8.0,
        )
        action = next(
            item
            for item in system.manager.remediation.get_action_log()
            if item["action"] == "drain_worker:w2"
        )
        timeline.append(
            {
                "timestamp": action["timestamp"],
                "event": "worker_drained",
                "worker_id": "w2",
                "reason": action["reason"],
            }
        )
        wait_for_deliveries(system.manager, initial_ids)
        before_attempts = [
            attempt["latency_ms"]
            for delivery_id in initial_ids
            for attempt in system.manager.delivery_repository.attempts(delivery_id)
        ]
        after_ids = submit_events(system, "slow-after", 8)
        wait_for_deliveries(system.manager, after_ids)
        after_attempts = [
            attempt
            for delivery_id in after_ids
            for attempt in system.manager.delivery_repository.attempts(delivery_id)
        ]
        result = scenario_metrics("slow_worker", system, started, timeline=timeline)
        result.update(
            {
                "slo_violation_detection_to_action_ms": round(
                    (action["timestamp"] - injected_at) * 1000.0, 2
                ),
                "p99_before_drain_ms": percentile(before_attempts, 0.99),
                "p99_after_drain_ms": percentile(
                    [attempt["latency_ms"] for attempt in after_attempts], 0.99
                ),
                "remediation_actions": system.manager.remediation.get_action_log(),
                "post_drain_workers": sorted(
                    {attempt["worker_id"] for attempt in after_attempts}
                ),
            }
        )
        result["passed"] = (
            result["events_delivered"] == 20
            and result["post_drain_workers"] == ["w1"]
            and result["p99_after_drain_ms"] < result["p99_before_drain_ms"]
        )
        timeline.append({"timestamp": time.time(), "event": "scenario_completed"})
        return result
    finally:
        system.close()


RUNNERS: dict[str, Callable[[], dict[str, Any]]] = {
    "baseline": run_baseline,
    "transient_500": run_transient_500,
    "rate_limit_429": run_rate_limit_429,
    "permanent_422": run_permanent_422,
    "commit_before_ack_loss": run_commit_before_ack_loss,
    "worker_death": run_worker_death,
    "manager_restart": run_manager_restart,
    "slow_worker": run_slow_worker,
}


def run_test_suite() -> dict[str, Any]:
    command = [sys.executable, "-m", "pytest", "-q"]
    started = time.time()
    completed = subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    output = "\n".join(part for part in (completed.stdout, completed.stderr) if part)
    match = re.search(r"(\d+) passed", output)
    return {
        "command": "python -m pytest -q",
        "passed": completed.returncode == 0,
        "test_count": int(match.group(1)) if match else None,
        "duration_ms": round((time.time() - started) * 1000.0, 2),
        "summary": output.strip().splitlines()[-1] if output.strip() else "no output",
    }


def git_revision() -> str:
    completed = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    return completed.stdout.strip() if completed.returncode == 0 else "unknown"


def tracked_worktree_dirty() -> bool:
    completed = subprocess.run(
        ["git", "status", "--porcelain", "--untracked-files=no"],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    return bool(completed.stdout.strip()) if completed.returncode == 0 else True


def build_report(payload: dict[str, Any]) -> str:
    lines = [
        "# Webhook Delivery Benchmark",
        "",
        f"Generated: `{payload['run_timestamp_utc']}`",
        f"Revision: `{payload['environment']['git_revision']}`",
        "Tracked working-tree changes included: "
        f"`{payload['environment']['tracked_worktree_changes_included']}`",
        f"Python: `{payload['environment']['python_version']}`",
        "",
        "## Result",
        "",
        f"All scenario gates passed: **{payload['all_scenarios_passed']}**",
        f"Regression suite: **{payload['tests']['summary']}**",
        "",
        "| Scenario | Delivered | Retried | DLQ | Attempts | Duplicate effects | Gate |",
        "|---|---:|---:|---:|---:|---:|---|",
    ]
    for result in payload["scenarios"]:
        lines.append(
            "| {scenario} | {events_delivered} | {events_retried} | "
            "{events_dead_lettered} | {http_attempts} | {duplicate_effects} | {passed} |".format(
                **result
            )
        )
    baseline = next(item for item in payload["scenarios"] if item["scenario"] == "baseline")
    ambiguity = next(
        item
        for item in payload["scenarios"]
        if item["scenario"] == "commit_before_ack_loss"
    )
    worker_death = next(
        item for item in payload["scenarios"] if item["scenario"] == "worker_death"
    )
    restart = next(
        item for item in payload["scenarios"] if item["scenario"] == "manager_restart"
    )
    slow = next(
        item for item in payload["scenarios"] if item["scenario"] == "slow_worker"
    )
    lines.extend(
        [
            "",
            "## Measured observations",
            "",
            f"- Baseline: {baseline['events_delivered']} local events delivered at "
            f"{baseline['throughput_events_per_second']} events/s; delivery latency "
            f"p50/p95/p99 was {baseline['delivery_latency_ms']['p50']}/"
            f"{baseline['delivery_latency_ms']['p95']}/"
            f"{baseline['delivery_latency_ms']['p99']} ms.",
            f"- Commit-before-ack ambiguity: {ambiguity['http_attempts']} HTTP attempts, "
            f"{ambiguity['duplicate_attempts']} duplicate receiver acknowledgement, "
            f"{ambiguity['logical_side_effects']} logical side effect, and "
            f"{ambiguity['duplicate_effects']} duplicate effects.",
            f"- Worker death: {worker_death['reclaimed_task_count']} task reclaimed, "
            f"{worker_death['lost_task_count']} lost, recovery completed in "
            f"{worker_death['recovery_time_ms']} ms.",
            f"- Manager restart: {restart['restart_recovery_count']} persisted delivery "
            f"recovered in {restart['restart_recovery_time_ms']} ms.",
            f"- Slow worker: drain action occurred in "
            f"{slow['slo_violation_detection_to_action_ms']} ms; measured p99 changed "
            f"from {slow['p99_before_drain_ms']} ms before drain to "
            f"{slow['p99_after_drain_ms']} ms for the post-drain sample.",
            "",
            "## Reproduce",
            "",
            "```bash",
            "python -m demo.webhook_delivery",
            "python -m demo.webhook_delivery --scenario commit_before_ack_loss",
            "python -m demo.webhook_delivery --scenario slow_worker",
            "```",
            "",
            "## Boundary",
            "",
            "These are deterministic local, single-machine measurements against a "
            "loopback receiver. The platform demonstrates at-least-once delivery and "
            "receiver-side effect idempotency for the controlled receipt protocol. It "
            "does not claim exactly-once network delivery, public-endpoint SSRF safety, "
            "multi-tenant isolation, or cloud-scale throughput.",
            "",
        ]
    )
    return "\n".join(lines)


def write_artifacts(payload: dict[str, Any]) -> None:
    results_dir = PROJECT_ROOT / "results"
    results_dir.mkdir(exist_ok=True)
    metrics_path = results_dir / "webhook_delivery_metrics.json"
    metrics_path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    timeline_path = results_dir / "webhook_incident_timeline.jsonl"
    timeline_lines = []
    for scenario in payload["scenarios"]:
        for event in scenario["timeline"]:
            timeline_lines.append(
                json.dumps(
                    {"scenario": scenario["scenario"], **event}, sort_keys=True
                )
            )
    timeline_path.write_text("\n".join(timeline_lines) + "\n")
    report_path = results_dir / "WEBHOOK_DELIVERY_REPORT.md"
    report_path.write_text(build_report(payload))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=SCENARIOS)
    parser.add_argument(
        "--write-artifacts",
        action="store_true",
        help="Write artifacts for a selected scenario (all scenarios write by default)",
    )
    parser.add_argument(
        "--skip-tests",
        action="store_true",
        help="Skip the regression suite (not allowed when writing full artifacts)",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="Suppress the JSON payload on stdout",
    )
    args = parser.parse_args()

    selected = [args.scenario] if args.scenario else list(SCENARIOS)
    scenario_results = [RUNNERS[name]() for name in selected]
    should_write = args.write_artifacts or args.scenario is None
    if should_write and args.skip_tests:
        parser.error("Full artifacts require a fresh regression-suite result")
    tests = (
        {"command": None, "passed": None, "test_count": None, "summary": "not run"}
        if args.skip_tests or not should_write
        else run_test_suite()
    )
    payload = {
        "run_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "environment": {
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            "git_revision": git_revision(),
            "tracked_worktree_changes_included": tracked_worktree_dirty(),
            "execution_boundary": "single machine, localhost only",
        },
        "tests": tests,
        "all_scenarios_passed": all(result["passed"] for result in scenario_results),
        "scenarios": scenario_results,
    }
    if should_write:
        write_artifacts(payload)
    if not args.quiet:
        print(json.dumps(payload, indent=2, sort_keys=True))
    if not payload["all_scenarios_passed"] or tests.get("passed") is False:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
