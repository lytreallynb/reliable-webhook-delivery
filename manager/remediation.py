"""Remediation executor for SLO-driven corrective actions.

Executes bounded actions (drain_worker, pause_intake, resume_intake)
and records structured action history.
"""

import json
import logging
import time
from typing import Any

logger = logging.getLogger(__name__)


class RemediationExecutor:
    """Execute remediation actions recommended by the SLO engine.

    Supported actions:
    - drain_worker:<worker_id> -- stop assigning new tasks to a worker
    - pause_intake -- stop dequeuing new tasks
    - resume_intake -- resume dequeuing tasks
    """

    def __init__(self, manager_ref: Any = None) -> None:
        self.intake_paused: bool = False
        self.drained_workers: set[str] = set()
        self.action_log: list[dict[str, Any]] = []
        self._manager = manager_ref

    def execute(self, actions: list[str], reason: str) -> list[dict[str, Any]]:
        """Execute supported remediation actions and return action records."""
        executed: list[dict[str, Any]] = []

        for action in actions:
            record = self._execute_one(action, reason)
            if record:
                self.action_log.append(record)
                executed.append(record)

        return executed

    def _execute_one(self, action: str, reason: str) -> dict[str, Any] | None:
        """Execute a single action and return the action record."""
        timestamp = time.time()

        if action.startswith("drain_worker:"):
            worker_id = action.split(":", 1)[1]
            if worker_id in self.drained_workers:
                return None  # already drained
            self.drained_workers.add(worker_id)
            record = {
                "timestamp": timestamp,
                "action": action,
                "reason": reason,
                "worker_id": worker_id,
            }
            logger.info(json.dumps({
                "event": "slo_remediation",
                "timestamp": timestamp,
                "action": action,
                "reason": reason,
            }))
            return record

        elif action == "pause_intake":
            if self.intake_paused:
                return None  # already paused
            self.intake_paused = True
            record = {
                "timestamp": timestamp,
                "action": action,
                "reason": reason,
            }
            logger.info(json.dumps({
                "event": "slo_remediation",
                "timestamp": timestamp,
                "action": action,
                "reason": reason,
            }))
            return record

        elif action == "resume_intake":
            if not self.intake_paused:
                return None  # already running
            self.intake_paused = False
            record = {
                "timestamp": timestamp,
                "action": action,
                "reason": reason,
            }
            logger.info(json.dumps({
                "event": "slo_remediation",
                "timestamp": timestamp,
                "action": action,
                "reason": reason,
            }))
            return record

        else:
            logger.warning("Unknown remediation action: %s", action)
            return None

    def get_action_log(self) -> list[dict[str, Any]]:
        """Return action history."""
        return list(self.action_log)
