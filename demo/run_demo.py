"""Demo scenarios for the SLO-aware incident automation controller.

Scenarios:
- baseline: Normal operation with 3 workers
- fault_injection: Worker failure and task reclamation
- reclamation: Task reclamation after worker death with dead-lettering
- slo_violation: SLO violation detection and automated remediation
"""

import argparse
import json
import logging
import os
import sys
import time
from typing import Any

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from manager.manager import Manager
from manager.slo_engine import SLOConfig
from worker.worker import Worker

logger = logging.getLogger("demo")

SCENARIOS = ["baseline", "fault_injection", "reclamation", "slo_violation"]


def find_free_ports(n: int = 2) -> list[int]:
    """Find n free ports."""
    import socket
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


def run_baseline() -> dict[str, Any]:
    """Baseline scenario: 3 workers process 30 tasks normally."""
    tcp_port, udp_port = find_free_ports(2)
    mgr = Manager(tcp_port=tcp_port, udp_port=udp_port)
    mgr._slo_enabled = False
    mgr.start()

    workers = []
    for i in range(3):
        w = Worker(f"w{i+1}", manager_tcp_port=tcp_port, manager_udp_port=udp_port)
        w.start()
        workers.append(w)

    time.sleep(0.5)  # let workers register

    num_tasks = 30
    for i in range(num_tasks):
        mgr.submit_task(f"task-{i+1}", {"duration_ms": 50 + (i % 5) * 10})

    # Wait for completion
    deadline = time.time() + 30
    while not mgr.task_queue.all_done() and time.time() < deadline:
        time.sleep(0.2)

    stats = mgr.task_queue.get_stats()

    for w in workers:
        w.stop()
    mgr.stop()

    result = {
        "scenario": "baseline",
        "scenario_name": "Baseline: normal operation",
        "tasks_submitted": num_tasks,
        "tasks_completed": stats.get("completed", 0),
        "tasks_failed": stats.get("failed", 0),
        "tasks_dead_lettered": stats.get("dead_lettered", 0),
        "passed": stats.get("completed", 0) == num_tasks,
    }
    return result


def run_fault_injection() -> dict[str, Any]:
    """Fault injection: kill a worker mid-execution and verify task reclamation."""
    tcp_port, udp_port = find_free_ports(2)
    mgr = Manager(
        tcp_port=tcp_port,
        udp_port=udp_port,
        heartbeat_timeout=3.0,
        health_check_interval=1.0,
    )
    mgr._slo_enabled = False
    mgr.start()

    workers = []
    for i in range(3):
        w = Worker(f"w{i+1}", manager_tcp_port=tcp_port, manager_udp_port=udp_port)
        w.start()
        workers.append(w)

    time.sleep(0.5)

    num_tasks = 30
    for i in range(num_tasks):
        mgr.submit_task(f"task-{i+1}", {"duration_ms": 80})

    time.sleep(2)

    # Kill worker w2
    workers[1].stop()
    logger.info("Killed worker w2 for fault injection")

    deadline = time.time() + 30
    while not mgr.task_queue.all_done() and time.time() < deadline:
        time.sleep(0.2)

    stats = mgr.task_queue.get_stats()
    completed = stats.get("completed", 0) + stats.get("failed", 0) + stats.get("dead_lettered", 0)

    for w in workers:
        w.stop()
    mgr.stop()

    result = {
        "scenario": "fault_injection",
        "scenario_name": "Fault injection: worker failure with task reclamation",
        "tasks_submitted": num_tasks,
        "tasks_completed": stats.get("completed", 0),
        "tasks_failed": stats.get("failed", 0),
        "tasks_dead_lettered": stats.get("dead_lettered", 0),
        "passed": completed >= num_tasks,
    }
    return result


def run_reclamation() -> dict[str, Any]:
    """Reclamation scenario: tasks reclaimed after worker death, some dead-lettered."""
    tcp_port, udp_port = find_free_ports(2)
    mgr = Manager(
        tcp_port=tcp_port,
        udp_port=udp_port,
        heartbeat_timeout=2.0,
        health_check_interval=1.0,
    )
    mgr._slo_enabled = False
    mgr.start()

    workers = []
    for i in range(2):
        w = Worker(f"w{i+1}", manager_tcp_port=tcp_port, manager_udp_port=udp_port)
        w.start()
        workers.append(w)

    time.sleep(0.5)

    num_tasks = 20
    for i in range(num_tasks):
        mgr.submit_task(f"task-{i+1}", {"duration_ms": 100})

    time.sleep(1.5)

    # Kill worker w1 -- its assigned tasks will be reclaimed
    workers[0].stop()
    logger.info("Killed worker w1 for reclamation test")

    deadline = time.time() + 30
    while not mgr.task_queue.all_done() and time.time() < deadline:
        time.sleep(0.2)

    stats = mgr.task_queue.get_stats()
    total_resolved = stats.get("completed", 0) + stats.get("failed", 0) + stats.get("dead_lettered", 0)

    for w in workers:
        w.stop()
    mgr.stop()

    result = {
        "scenario": "reclamation",
        "scenario_name": "Task reclamation after worker death",
        "tasks_submitted": num_tasks,
        "tasks_completed": stats.get("completed", 0),
        "tasks_failed": stats.get("failed", 0),
        "tasks_dead_lettered": stats.get("dead_lettered", 0),
        "passed": total_resolved >= num_tasks,
    }
    return result


def run_slo_violation() -> dict[str, Any]:
    """SLO violation scenario: detect violation, drain slow worker, measure improvement.

    Before/after p99 comparison uses N=20 tasks:
    - before_remediation: p99 over the last 20 completed tasks before the first remediation action
    - after_remediation: p99 over the first 20 completed tasks after the first remediation action
    """
    tcp_port, udp_port = find_free_ports(2)

    slo_config = SLOConfig(
        success_rate_target=0.995,
        p99_latency_target_ms=400.0,
        evaluation_interval_seconds=1.0,
        worker_latency_multiplier_for_drain=2.0,
        min_samples_for_action=8,
    )

    mgr = Manager(
        tcp_port=tcp_port,
        udp_port=udp_port,
        heartbeat_timeout=5.0,
        health_check_interval=2.0,
        slo_config=slo_config,
    )
    mgr.start()

    workers = []
    for i in range(3):
        w = Worker(f"w{i+1}", manager_tcp_port=tcp_port, manager_udp_port=udp_port)
        w.start()
        workers.append(w)

    time.sleep(0.5)

    # N=20 for before/after p99 comparison
    COMPARISON_N = 20

    # Track results for before/after measurement
    results_before_remediation: list[float] = []
    results_after_remediation: list[float] = []
    first_remediation_time: list[float] = []  # mutable container for closure

    def on_result(task_id: str, worker_id: str, status: str, latency_ms: float) -> None:
        if first_remediation_time:
            results_after_remediation.append(latency_ms)
        else:
            results_before_remediation.append(latency_ms)

    mgr.on_result.append(on_result)

    # Submit tasks in two waves so there are pending tasks when degradation starts.
    # Wave 1: establish a baseline with normal tasks.
    num_tasks = 80
    for i in range(20):
        duration = 100 + (i % 5) * 20  # 100-180ms
        mgr.submit_task(f"task-{i+1}", {"duration_ms": duration})

    time.sleep(2.0)

    # Degrade worker w2 -- make it 10x slower
    workers[1].degrade(factor=10.0)
    logger.info("Degraded worker w2 (10x slowdown)")

    # Wave 2: submit remaining tasks while w2 is degraded.
    # These will show a clear latency difference between workers.
    for i in range(20, num_tasks):
        duration = 100 + (i % 5) * 20  # 100-180ms
        mgr.submit_task(f"task-{i+1}", {"duration_ms": duration})

    # Wait for SLO engine to detect and remediate
    deadline = time.time() + 60
    while not mgr.task_queue.all_done() and time.time() < deadline:
        time.sleep(0.3)
        # Check if remediation happened
        if not first_remediation_time and mgr.remediation.action_log:
            first_remediation_time.append(time.time())

    stats = mgr.task_queue.get_stats()
    action_log = mgr.remediation.get_action_log()

    # Compute before/after p99
    def compute_p99(latencies: list[float]) -> float:
        if not latencies:
            return 0.0
        s = sorted(latencies)
        idx = max(0, int(len(s) * 0.99) - 1)
        return s[idx]

    p99_before = compute_p99(results_before_remediation[-COMPARISON_N:])
    p99_after = compute_p99(results_after_remediation[:COMPARISON_N])

    start_time = time.time()
    slo_actions = []
    for a in action_log:
        slo_actions.append({
            "action": a["action"],
            "reason": a["reason"],
            "elapsed_s": round(a["timestamp"] - (start_time - 60), 1),
        })

    violations_detected = sum(
        1 for a in action_log
        if "above_target" in a.get("reason", "") or "below_target" in a.get("reason", "")
    )

    for w in workers:
        w.stop()
    mgr.stop()

    total_completed = stats.get("completed", 0) + stats.get("failed", 0)
    total_resolved = total_completed + stats.get("dead_lettered", 0)

    passed = (
        total_resolved >= num_tasks
        and len(action_log) > 0
        and violations_detected > 0
        and (p99_after < p99_before if p99_after > 0 and p99_before > 0 else False)
    )

    result = {
        "scenario": "slo_violation",
        "scenario_name": "SLO violation with automated remediation",
        "tasks_submitted": num_tasks,
        "tasks_completed": total_resolved,
        "tasks_dead_lettered": stats.get("dead_lettered", 0),
        "slo_actions": slo_actions,
        "slo_metrics": {
            "success_rate_sli": round(mgr.sli_collector.success_rate(), 4),
            "p99_latency_before_remediation_ms": round(p99_before, 1),
            "p99_latency_after_remediation_ms": round(p99_after, 1),
            "budget_violations_detected": violations_detected,
            "remediation_actions_executed": len(action_log),
        },
        "passed": passed,
    }
    return result


def run_scenario(name: str) -> dict[str, Any]:
    """Run a single scenario by name."""
    runners = {
        "baseline": run_baseline,
        "fault_injection": run_fault_injection,
        "reclamation": run_reclamation,
        "slo_violation": run_slo_violation,
    }
    if name not in runners:
        raise ValueError(f"Unknown scenario: {name}. Available: {list(runners.keys())}")
    return runners[name]()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run demo scenarios")
    parser.add_argument(
        "--scenario",
        choices=SCENARIOS,
        help="Run a specific scenario (default: all)",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output results as JSON",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )

    scenarios = [args.scenario] if args.scenario else SCENARIOS

    all_results = []
    all_passed = True

    for name in scenarios:
        print(f"\n{'='*60}")
        print(f"Running scenario: {name}")
        print(f"{'='*60}")

        result = run_scenario(name)
        all_results.append(result)

        if args.json:
            print(json.dumps(result, indent=2))
        else:
            print(f"  Scenario: {result['scenario_name']}")
            print(f"  Tasks submitted: {result['tasks_submitted']}")
            print(f"  Tasks completed: {result.get('tasks_completed', 'N/A')}")
            print(f"  Tasks dead-lettered: {result.get('tasks_dead_lettered', 0)}")
            if "slo_actions" in result:
                print(f"  SLO actions: {len(result['slo_actions'])}")
                for a in result["slo_actions"]:
                    print(f"    - {a['action']} (reason: {a['reason']})")
            if "slo_metrics" in result:
                m = result["slo_metrics"]
                print(f"  SLO metrics:")
                print(f"    Success rate: {m['success_rate_sli']}")
                print(f"    p99 before remediation: {m['p99_latency_before_remediation_ms']}ms")
                print(f"    p99 after remediation: {m['p99_latency_after_remediation_ms']}ms")
                print(f"    Violations detected: {m['budget_violations_detected']}")
                print(f"    Remediation actions: {m['remediation_actions_executed']}")
            print(f"  Passed: {result['passed']}")

        if not result["passed"]:
            all_passed = False

    print(f"\n{'='*60}")
    print(f"Overall: {'ALL PASSED' if all_passed else 'SOME FAILED'}")
    print(f"{'='*60}")

    if not all_passed:
        sys.exit(1)


if __name__ == "__main__":
    main()
