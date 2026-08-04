"""Phase 2 tests: SLI Collector, SLO Engine, Remediation Executor, and integration.

At least 10 tests required per the Phase 2 spec.
"""

import socket
import time

import pytest

from metrics.sli_collector import SLICollector
from manager.slo_engine import SLOConfig, SLOEngine, SLOStatus
from manager.remediation import RemediationExecutor


# ---- A. SLI Collector tests ----

class TestSLICollectorSuccessRate:
    def test_all_successes(self) -> None:
        c = SLICollector(window_seconds=60)
        for i in range(10):
            c.record_task(f"t{i}", success=True, latency_ms=100.0)
        assert c.success_rate() == 1.0

    def test_mixed_success_failure(self) -> None:
        c = SLICollector(window_seconds=60)
        for i in range(8):
            c.record_task(f"t{i}", success=True, latency_ms=100.0)
        for i in range(2):
            c.record_task(f"f{i}", success=False, latency_ms=100.0)
        assert c.success_rate() == pytest.approx(0.8)

    def test_all_failures(self) -> None:
        c = SLICollector(window_seconds=60)
        for i in range(5):
            c.record_task(f"f{i}", success=False, latency_ms=100.0)
        assert c.success_rate() == 0.0


class TestSLICollectorLatency:
    def test_p99_latency(self) -> None:
        c = SLICollector(window_seconds=60)
        # 99 fast tasks + 1 slow task
        for i in range(99):
            c.record_task(f"t{i}", success=True, latency_ms=100.0)
        c.record_task("slow", success=True, latency_ms=5000.0)
        p99 = c.p99_latency_ms()
        assert p99 == 5000.0

    def test_p99_with_few_samples(self) -> None:
        c = SLICollector(window_seconds=60)
        c.record_task("t1", success=True, latency_ms=200.0)
        c.record_task("t2", success=True, latency_ms=300.0)
        p99 = c.p99_latency_ms()
        # With 2 samples, p99 index = max(0, int(2*0.99)-1) = max(0,0) = 0
        assert p99 in [200.0, 300.0]


class TestSLICollectorWindow:
    def test_rolling_window_eviction(self) -> None:
        c = SLICollector(window_seconds=1)
        c.record_task("t1", success=True, latency_ms=100.0)
        assert c.task_count() == 1
        time.sleep(1.2)
        assert c.task_count() == 0

    def test_empty_window_defaults(self) -> None:
        c = SLICollector(window_seconds=60)
        assert c.success_rate() == 1.0
        assert c.p99_latency_ms() == 0.0
        assert c.task_count() == 0


class TestSLICollectorWorkerSummary:
    def test_per_worker_latency_summary(self) -> None:
        c = SLICollector(window_seconds=60)
        c.record_task("t1", success=True, latency_ms=100.0, worker_id="w1")
        c.record_task("t2", success=True, latency_ms=200.0, worker_id="w1")
        c.record_task("t3", success=True, latency_ms=500.0, worker_id="w2")
        summary = c.worker_latency_summary()
        assert summary["w1"] == pytest.approx(150.0)
        assert summary["w2"] == pytest.approx(500.0)


# ---- B. SLO Engine tests ----

class TestSLOEngineViolations:
    def test_detect_success_rate_violation(self) -> None:
        c = SLICollector(window_seconds=60)
        for i in range(90):
            c.record_task(f"t{i}", success=True, latency_ms=100.0)
        for i in range(10):
            c.record_task(f"f{i}", success=False, latency_ms=100.0)
        engine = SLOEngine(SLOConfig(success_rate_target=0.995), c)
        status = engine.evaluate()
        assert "success_rate_below_target" in status.violations

    def test_detect_latency_violation(self) -> None:
        c = SLICollector(window_seconds=60)
        for i in range(10):
            c.record_task(f"t{i}", success=True, latency_ms=800.0)
        engine = SLOEngine(SLOConfig(p99_latency_target_ms=500.0), c)
        status = engine.evaluate()
        assert "p99_latency_above_target" in status.violations

    def test_healthy_case_no_violations(self) -> None:
        c = SLICollector(window_seconds=60)
        for i in range(20):
            c.record_task(f"t{i}", success=True, latency_ms=100.0)
        engine = SLOEngine(SLOConfig(), c)
        status = engine.evaluate()
        assert status.violations == []


class TestSLOEngineBudget:
    def test_budget_normalized_and_bounded(self) -> None:
        c = SLICollector(window_seconds=60)
        for i in range(20):
            c.record_task(f"t{i}", success=True, latency_ms=100.0)
        engine = SLOEngine(SLOConfig(), c)
        budget = engine.compute_error_budget()
        assert 0.0 <= budget["success_rate_remaining"] <= 1.0
        assert 0.0 <= budget["latency_remaining"] <= 1.0

    def test_budget_exhausted_on_failure(self) -> None:
        c = SLICollector(window_seconds=60)
        for i in range(5):
            c.record_task(f"f{i}", success=False, latency_ms=100.0)
        engine = SLOEngine(SLOConfig(success_rate_target=0.995), c)
        budget = engine.compute_error_budget()
        assert budget["success_rate_exhausted"] is True
        assert budget["success_rate_remaining"] == 0.0


class TestSLOEngineActions:
    def test_recommend_drain_worker_when_one_is_slow(self) -> None:
        c = SLICollector(window_seconds=60)
        # w1 is fast, w2 is very slow
        for i in range(10):
            c.record_task(f"t{i}", success=True, latency_ms=100.0, worker_id="w1")
        for i in range(10):
            c.record_task(f"s{i}", success=True, latency_ms=800.0, worker_id="w2")
        engine = SLOEngine(
            SLOConfig(p99_latency_target_ms=500.0, min_samples_for_action=5),
            c,
        )
        status = engine.evaluate()
        worker_states = {"w1": "alive", "w2": "alive"}
        actions = engine.recommend_actions(status, worker_states)
        assert any("drain_worker:w2" in a for a in actions)

    def test_recommend_pause_intake_on_success_rate_violation(self) -> None:
        c = SLICollector(window_seconds=60)
        # High failure rate triggers pause_intake
        for i in range(10):
            c.record_task(f"t{i}", success=False, latency_ms=100.0, worker_id="w1")
        for i in range(10):
            c.record_task(f"s{i}", success=False, latency_ms=100.0, worker_id="w2")
        engine = SLOEngine(
            SLOConfig(success_rate_target=0.995, min_samples_for_action=5),
            c,
        )
        status = engine.evaluate()
        worker_states = {"w1": "alive", "w2": "alive"}
        actions = engine.recommend_actions(status, worker_states)
        assert "pause_intake" in actions

    def test_no_action_with_insufficient_samples(self) -> None:
        c = SLICollector(window_seconds=60)
        for i in range(3):
            c.record_task(f"t{i}", success=False, latency_ms=800.0)
        engine = SLOEngine(
            SLOConfig(min_samples_for_action=10),
            c,
        )
        status = engine.evaluate()
        actions = engine.recommend_actions(status, {"w1": "alive"})
        assert actions == []


# ---- C. Remediation Executor tests ----

class TestRemediationExecutor:
    def test_drain_worker(self) -> None:
        r = RemediationExecutor()
        records = r.execute(["drain_worker:w2"], reason="p99_too_high")
        assert len(records) == 1
        assert "w2" in r.drained_workers
        assert records[0]["action"] == "drain_worker:w2"

    def test_pause_intake(self) -> None:
        r = RemediationExecutor()
        records = r.execute(["pause_intake"], reason="budget_exhausted")
        assert len(records) == 1
        assert r.intake_paused is True

    def test_resume_intake(self) -> None:
        r = RemediationExecutor()
        r.intake_paused = True
        records = r.execute(["resume_intake"], reason="slo_recovered")
        assert len(records) == 1
        assert r.intake_paused is False

    def test_action_log_recorded(self) -> None:
        r = RemediationExecutor()
        r.execute(["drain_worker:w1"], reason="slow")
        r.execute(["pause_intake"], reason="bad")
        log = r.get_action_log()
        assert len(log) == 2
        assert log[0]["action"] == "drain_worker:w1"
        assert log[1]["action"] == "pause_intake"

    def test_drained_worker_tracked(self) -> None:
        r = RemediationExecutor()
        r.execute(["drain_worker:w1"], reason="slow")
        r.execute(["drain_worker:w3"], reason="slow")
        assert r.drained_workers == {"w1", "w3"}

    def test_pause_already_paused_is_noop(self) -> None:
        r = RemediationExecutor()
        r.intake_paused = True
        records = r.execute(["pause_intake"], reason="already")
        assert len(records) == 0

    def test_resume_when_not_paused_is_noop(self) -> None:
        r = RemediationExecutor()
        records = r.execute(["resume_intake"], reason="not_paused")
        assert len(records) == 0


# ---- D. Integration tests ----

def find_free_ports(n: int = 2) -> list[int]:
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


class TestSLOIntegration:
    def test_drained_worker_gets_no_new_tasks(self) -> None:
        from manager.manager import Manager
        from worker.worker import Worker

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

        # Drain w1
        mgr.remediation.execute(["drain_worker:w1"], reason="test")

        results_by_worker: dict[str, int] = {}

        def on_result(task_id: str, worker_id: str, status: str, latency_ms: float) -> None:
            results_by_worker[worker_id] = results_by_worker.get(worker_id, 0) + 1

        mgr.on_result.append(on_result)

        for i in range(6):
            mgr.submit_task(f"t{i+1}", {"duration_ms": 30})

        deadline = time.time() + 10
        while not mgr.task_queue.all_done() and time.time() < deadline:
            time.sleep(0.1)

        # w1 should have received 0 tasks after drain
        assert results_by_worker.get("w1", 0) == 0
        assert results_by_worker.get("w2", 0) == 6

        for w in workers:
            w.stop()
        mgr.stop()

    def test_paused_intake_prevents_dequeue(self) -> None:
        from manager.manager import Manager
        from worker.worker import Worker

        tcp_port, udp_port = find_free_ports(2)
        mgr = Manager(tcp_port=tcp_port, udp_port=udp_port)
        mgr._slo_enabled = False
        mgr.start()

        w = Worker("w1", manager_tcp_port=tcp_port, manager_udp_port=udp_port)
        w.start()
        time.sleep(0.3)

        # Pause intake
        mgr.remediation.intake_paused = True

        mgr.submit_task("t1", {"duration_ms": 30})
        mgr.submit_task("t2", {"duration_ms": 30})

        time.sleep(1.0)

        # Tasks should still be pending
        assert mgr.task_queue.pending_count() == 2
        assert mgr.task_queue.completed_count() == 0

        # Resume and let them complete
        mgr.remediation.intake_paused = False

        deadline = time.time() + 10
        while not mgr.task_queue.all_done() and time.time() < deadline:
            time.sleep(0.1)

        assert mgr.task_queue.completed_count() == 2

        w.stop()
        mgr.stop()
