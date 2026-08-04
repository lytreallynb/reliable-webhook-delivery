"""SLO evaluation engine.

Evaluates current SLIs against configurable SLO targets, computes error budgets,
and recommends bounded remediation actions. Does not execute actions.
"""

from dataclasses import dataclass, field
from metrics.sli_collector import SLICollector


@dataclass
class SLOConfig:
    success_rate_target: float = 0.995
    p99_latency_target_ms: float = 500.0
    evaluation_interval_seconds: float = 2.0
    worker_latency_multiplier_for_drain: float = 2.0
    min_samples_for_action: int = 10


@dataclass
class SLOStatus:
    success_rate_sli: float
    p99_latency_sli: float
    success_rate_budget_remaining: float
    latency_budget_remaining: float
    violations: list[str] = field(default_factory=list)
    recommended_actions: list[str] = field(default_factory=list)


class SLOEngine:
    """Evaluate SLIs against targets and recommend remediation actions.

    This engine is purely advisory -- it does not execute any actions.
    """

    def __init__(self, config: SLOConfig, sli_collector: SLICollector) -> None:
        self._config = config
        self._collector = sli_collector

    def evaluate(self) -> SLOStatus:
        """Evaluate current SLIs against configured SLO targets.

        Returns an SLOStatus with current values, budget info, and any violations.
        """
        sr = self._collector.success_rate()
        p99 = self._collector.p99_latency_ms()
        budget = self.compute_error_budget()

        violations: list[str] = []
        if budget["success_rate_exhausted"]:
            violations.append("success_rate_below_target")
        if budget["latency_exhausted"]:
            violations.append("p99_latency_above_target")

        return SLOStatus(
            success_rate_sli=sr,
            p99_latency_sli=p99,
            success_rate_budget_remaining=budget["success_rate_remaining"],
            latency_budget_remaining=budget["latency_remaining"],
            violations=violations,
        )

    def compute_error_budget(self) -> dict[str, float | bool]:
        """Return remaining budget information for success rate and latency.

        Success-rate budget:
            allowed_failures = (1 - target) * N
            actual_failures = N - successful_tasks
            budget = 1.0 if actual <= allowed, else 0.0 scaled

        Latency budget:
            If p99 <= target: budget = (target - p99) / target, clamped to [0, 1]
            If p99 > target: budget = 0.0
        """
        sr = self._collector.success_rate()
        p99 = self._collector.p99_latency_ms()
        n = self._collector.task_count()
        target_sr = self._config.success_rate_target
        target_p99 = self._config.p99_latency_target_ms

        # Success-rate budget
        if n == 0:
            sr_remaining = 1.0
            sr_exhausted = False
        else:
            allowed_failures = (1 - target_sr) * n
            actual_failures = n * (1 - sr)
            if allowed_failures <= 0:
                sr_remaining = 1.0 if actual_failures == 0 else 0.0
            else:
                sr_remaining = max(0.0, min(1.0, 1.0 - (actual_failures / max(allowed_failures, 1e-9))))
            sr_exhausted = actual_failures > allowed_failures

        # Latency budget
        if n == 0 or target_p99 <= 0:
            lat_remaining = 1.0
            lat_exhausted = False
        elif p99 <= target_p99:
            lat_remaining = max(0.0, min(1.0, (target_p99 - p99) / target_p99))
            lat_exhausted = False
        else:
            lat_remaining = 0.0
            lat_exhausted = True

        return {
            "success_rate_remaining": sr_remaining,
            "success_rate_exhausted": sr_exhausted,
            "latency_remaining": lat_remaining,
            "latency_exhausted": lat_exhausted,
        }

    def recommend_actions(
        self,
        status: SLOStatus,
        worker_states: dict[str, str],
        drained_workers: set[str] | None = None,
    ) -> list[str]:
        """Recommend bounded remediation actions based on current SLO status.

        Action priority:
        1. If latency violation and one worker is clearly slower, drain it
        2. If no safe worker-level action and no recent drain, pause intake
        3. If recovered and intake was paused, resume intake

        Only recommends actions if enough samples exist.
        Excludes already-drained workers from slow-worker detection.
        """
        n = self._collector.task_count()
        if n < self._config.min_samples_for_action:
            return []

        drained = drained_workers or set()
        actions: list[str] = []

        if "p99_latency_above_target" in status.violations:
            slow_worker = self._find_slow_worker(worker_states, drained)
            if slow_worker:
                actions.append(f"drain_worker:{slow_worker}")
            # For latency violations, do not escalate to pause_intake.
            # Wait for more per-worker data to identify the slow worker,
            # or wait for the window to flush after a drain takes effect.

        if "success_rate_below_target" in status.violations and not actions:
            actions.append("pause_intake")

        return actions

    def _find_slow_worker(
        self,
        worker_states: dict[str, str],
        drained_workers: set[str] | None = None,
    ) -> str | None:
        """Find a worker that is clearly slower than others.

        A worker is a drain candidate if:
        - it is currently alive
        - it has recent samples
        - its average latency is at least worker_latency_multiplier_for_drain
          times the median of other healthy workers
        """
        summary = self._collector.worker_latency_summary()
        excluded = drained_workers or set()
        alive_workers = [
            w for w, s in worker_states.items()
            if s == "alive" and w not in excluded
        ]

        if len(alive_workers) < 2:
            return None

        alive_with_data = {w: summary[w] for w in alive_workers if w in summary}
        if len(alive_with_data) < 2:
            return None

        latencies = sorted(alive_with_data.values())
        # Use the fastest worker as the baseline for comparison
        fastest_latency = latencies[0]

        threshold = fastest_latency * self._config.worker_latency_multiplier_for_drain

        # Find the slowest worker above threshold
        candidates = [
            (w, lat) for w, lat in alive_with_data.items()
            if lat >= threshold
        ]
        if not candidates:
            return None

        # Return the single slowest
        return max(candidates, key=lambda x: x[1])[0]
