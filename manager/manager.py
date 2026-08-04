"""Central manager that coordinates task dispatch, worker health, and SLO evaluation."""

import json
import logging
import socket
import threading
import time
from typing import Any

from common.protocol import (
    MSG_HEARTBEAT,
    MSG_REGISTER,
    MSG_REGISTERED,
    MSG_TASK_ASSIGN,
    MSG_TASK_RESULT,
    decode_message,
    recv_message,
    send_message,
)
from common.task_queue import TaskQueue
from delivery.endpoint_registry import EndpointRegistry
from delivery.repository import DeliveryRepository
from manager.health_tracker import HealthTracker
from metrics.sli_collector import SLICollector
from manager.slo_engine import SLOConfig, SLOEngine
from manager.remediation import RemediationExecutor

logger = logging.getLogger(__name__)


class Manager:
    """Central coordinator for the distributed task system.

    Owns the dispatch loop, result handling, heartbeat tracking,
    task reclamation, SLI collection, SLO evaluation, and remediation.
    """

    def __init__(
        self,
        tcp_port: int = 9000,
        udp_port: int = 9001,
        host: str = "127.0.0.1",
        heartbeat_timeout: float = 5.0,
        health_check_interval: float = 2.0,
        dispatch_interval: float = 0.1,
        db_path: str = ":memory:",
        slo_config: SLOConfig | None = None,
        endpoint_registry: EndpointRegistry | None = None,
        retry_delays: tuple[float, ...] = (1.0, 2.0, 4.0),
    ) -> None:
        self.host = host
        self.tcp_port = tcp_port
        self.udp_port = udp_port
        self.dispatch_interval = dispatch_interval
        self.health_check_interval = health_check_interval

        # Core Phase 1 components
        self.task_queue = TaskQueue(db_path=db_path)
        self.delivery_repository = DeliveryRepository(db_path=db_path)
        self.endpoint_registry = endpoint_registry or EndpointRegistry()
        self.retry_delays = retry_delays
        self.health_tracker = HealthTracker(timeout_seconds=heartbeat_timeout)

        # Worker connections: worker_id -> socket
        self._worker_socks: dict[str, socket.socket] = {}
        self._worker_lock = threading.Lock()

        # Task ownership: task_id -> worker_id
        self._task_owner: dict[str, str] = {}
        self._task_owner_lock = threading.Lock()
        self._webhook_result_lock = threading.Lock()
        self._rr_index = 0  # round-robin counter

        # Phase 2 components
        self.sli_collector = SLICollector(window_seconds=15)
        slo_cfg = slo_config or SLOConfig()
        self.slo_engine = SLOEngine(config=slo_cfg, sli_collector=self.sli_collector)
        self.remediation = RemediationExecutor(manager_ref=self)
        self._slo_eval_interval = slo_cfg.evaluation_interval_seconds
        self._slo_enabled = True

        # Server sockets
        self._tcp_server: socket.socket | None = None
        self._udp_server: socket.socket | None = None

        # Control
        self._running = False
        self._threads: list[threading.Thread] = []

        # Callbacks for demo/test observation
        self.on_result: list[Any] = []

    def start(self) -> None:
        """Start the manager server and all background loops."""
        self._running = True

        # TCP server
        self._tcp_server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._tcp_server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._tcp_server.settimeout(1.0)
        self._tcp_server.bind((self.host, self.tcp_port))
        self._tcp_server.listen(16)

        # UDP server
        self._udp_server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._udp_server.settimeout(1.0)
        self._udp_server.bind((self.host, self.udp_port))

        # Start background threads
        threads_to_start = [
            ("tcp_accept", self._tcp_accept_loop),
            ("udp_heartbeat", self._udp_heartbeat_loop),
            ("dispatch", self._dispatch_loop),
            ("health_check", self._health_check_loop),
            ("slo_eval", self._slo_evaluation_loop),
        ]
        for name, target in threads_to_start:
            t = threading.Thread(target=target, name=name, daemon=True)
            t.start()
            self._threads.append(t)

    def stop(self) -> None:
        """Shut down the manager."""
        self._running = False
        if self._tcp_server:
            try:
                self._tcp_server.close()
            except OSError:
                pass
        if self._udp_server:
            try:
                self._udp_server.close()
            except OSError:
                pass
        with self._worker_lock:
            for sock in self._worker_socks.values():
                try:
                    sock.close()
                except OSError:
                    pass
            self._worker_socks.clear()
        self.task_queue.close()
        self.delivery_repository.close()

    def submit_task(self, task_id: str, payload: dict[str, Any] | None = None) -> None:
        """Submit a task to the queue."""
        self.task_queue.enqueue(task_id, payload)

    def submit_delivery(
        self,
        event_id: str,
        event_type: str,
        endpoint_key: str,
        payload: dict[str, Any],
    ) -> tuple[dict[str, Any], bool]:
        """Persist and enqueue one idempotent webhook delivery."""
        endpoint = self.endpoint_registry.resolve(endpoint_key)
        encoded_size = len(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
        if encoded_size > 64 * 1024:
            raise ValueError("Delivery payload exceeds the 64 KiB MVP limit")
        delivery, created = self.delivery_repository.create_or_get(
            event_id=event_id,
            event_type=event_type,
            endpoint_key=endpoint_key,
            payload=payload,
        )
        if created:
            task_payload = {
                "kind": "webhook_delivery",
                "delivery_id": delivery["delivery_id"],
                "event_id": event_id,
                "event_type": event_type,
                "endpoint_key": endpoint_key,
                "payload": payload,
                "payload_sha256": delivery["payload_sha256"],
                "idempotency_key": delivery["idempotency_key"],
                "attempt": 1,
                "max_attempts": len(self.retry_delays) + 1,
                "timeout_ms": endpoint.timeout_ms,
            }
            self.task_queue.enqueue(
                delivery["delivery_id"],
                task_payload,
                max_retries=len(self.retry_delays),
            )
        return delivery, created

    def _tcp_accept_loop(self) -> None:
        """Accept incoming TCP connections from workers."""
        while self._running:
            try:
                conn, addr = self._tcp_server.accept()
                conn.settimeout(5.0)
                t = threading.Thread(
                    target=self._handle_worker_connection,
                    args=(conn,),
                    daemon=True,
                )
                t.start()
            except socket.timeout:
                continue
            except OSError:
                if not self._running:
                    break

    def _handle_worker_connection(self, conn: socket.socket) -> None:
        """Handle a single worker TCP connection."""
        worker_id = None
        try:
            # First message should be registration
            msg = recv_message(conn)
            if msg is None or msg.get("type") != MSG_REGISTER:
                conn.close()
                return
            worker_id = msg["worker_id"]
            with self._worker_lock:
                self._worker_socks[worker_id] = conn
            self.health_tracker.record_heartbeat(worker_id)

            send_message(conn, {"type": MSG_REGISTERED, "worker_id": worker_id})
            logger.info(json.dumps({
                "event": "worker_registered",
                "worker_id": worker_id,
            }))

            # Listen for results
            conn.settimeout(2.0)
            while self._running:
                try:
                    msg = recv_message(conn)
                    if msg is None:
                        break
                    if msg.get("type") == MSG_TASK_RESULT:
                        self._handle_result(msg)
                except socket.timeout:
                    continue
                except (OSError, ValueError):
                    break
        finally:
            if worker_id:
                with self._worker_lock:
                    self._worker_socks.pop(worker_id, None)
            try:
                conn.close()
            except OSError:
                pass

    def _handle_result(self, msg: dict[str, Any]) -> None:
        """Process a task result from a worker."""
        if msg.get("kind") == "webhook_delivery":
            self._handle_webhook_result(msg)
            return
        task_id = msg["task_id"]
        worker_id = msg.get("worker_id", "unknown")
        status = msg.get("status", "failure")
        latency_ms = msg.get("latency_ms", 0.0)

        self.task_queue.complete(task_id, status="completed" if status == "success" else "failed")
        with self._task_owner_lock:
            self._task_owner.pop(task_id, None)

        # Feed into SLI collector
        self.sli_collector.record_task(
            task_id=task_id,
            success=(status == "success"),
            latency_ms=latency_ms,
            worker_id=worker_id,
        )

        logger.info(json.dumps({
            "event": "task_completed",
            "task_id": task_id,
            "worker_id": worker_id,
            "status": status,
            "latency_ms": round(latency_ms, 2),
        }))

        # Notify observers
        for cb in self.on_result:
            try:
                cb(task_id, worker_id, status, latency_ms)
            except Exception:
                pass

    def _handle_webhook_result(self, msg: dict[str, Any]) -> None:
        """Persist a webhook attempt and apply retry or terminal transitions."""
        with self._webhook_result_lock:
            self._handle_webhook_result_locked(msg)

    def _handle_webhook_result_locked(self, msg: dict[str, Any]) -> None:
        """Serialize webhook state transitions and reject stale worker results."""
        task_id = msg["task_id"]
        worker_id = msg.get("worker_id", "unknown")
        outcome = msg.get("outcome", "permanent_failure")
        latency_ms = float(msg.get("latency_ms", 0.0))
        error_class = msg.get("error_class")
        http_status = msg.get("http_status")
        receipt_id = msg.get("receipt_id")
        attempt = int(msg.get("attempt", 1))
        next_attempt_at: float | None = None

        if self.delivery_repository.attempt_exists(msg["delivery_id"], attempt):
            logger.info(
                json.dumps(
                    {
                        "event": "duplicate_webhook_result_ignored",
                        "delivery_id": msg["delivery_id"],
                        "attempt": attempt,
                        "worker_id": worker_id,
                    }
                )
            )
            return
        task = self.task_queue.get_task(task_id)
        expected_attempt = int(task.get("retries", 0)) + 1 if task else None
        if (
            task is None
            or task.get("status") != "assigned"
            or task.get("worker_id") != worker_id
            or expected_attempt != attempt
        ):
            logger.info(
                json.dumps(
                    {
                        "event": "stale_webhook_result_ignored",
                        "delivery_id": msg["delivery_id"],
                        "attempt": attempt,
                        "worker_id": worker_id,
                    }
                )
            )
            return

        try:
            if outcome == "success":
                self.task_queue.complete(
                    task_id, "completed", expected_worker_id=worker_id
                )
                delivery_status = "delivered"
            elif outcome == "retryable_failure":
                delay_index = min(max(attempt - 1, 0), len(self.retry_delays) - 1)
                delay = self.retry_delays[delay_index] if self.retry_delays else 0.0
                task_state = self.task_queue.schedule_retry(
                    task_id,
                    error_class or "retryable_failure",
                    delay,
                    expected_worker_id=worker_id,
                )
                task = self.task_queue.get_task(task_id)
                next_attempt_at = task.get("next_attempt_at") if task else None
                delivery_status = task_state
            else:
                self.task_queue.dead_letter(
                    task_id, expected_worker_id=worker_id
                )
                delivery_status = "dead_lettered"
        except ValueError:
            logger.info(
                json.dumps(
                    {
                        "event": "raced_webhook_result_ignored",
                        "delivery_id": msg["delivery_id"],
                        "attempt": attempt,
                        "worker_id": worker_id,
                    }
                )
            )
            return

        with self._task_owner_lock:
            self._task_owner.pop(task_id, None)
        self.delivery_repository.record_attempt(
            delivery_id=msg["delivery_id"],
            attempt=attempt,
            worker_id=worker_id,
            outcome=outcome,
            latency_ms=latency_ms,
            status=delivery_status,
            http_status=http_status,
            error_class=error_class,
            next_attempt_at=next_attempt_at,
            receipt_id=receipt_id,
            receiver_duplicate=bool(msg.get("duplicate", False)),
            duplicate_effect=False,
        )
        self.sli_collector.record_task(
            task_id=task_id,
            success=(outcome == "success"),
            latency_ms=latency_ms,
            worker_id=worker_id,
        )
        logger.info(
            json.dumps(
                {
                    "event": "webhook_attempt_completed",
                    "delivery_id": msg["delivery_id"],
                    "attempt": attempt,
                    "worker_id": worker_id,
                    "outcome": outcome,
                    "delivery_status": delivery_status,
                    "http_status": http_status,
                    "error_class": error_class,
                    "receiver_duplicate": bool(msg.get("duplicate", False)),
                    "latency_ms": round(latency_ms, 2),
                }
            )
        )
        for callback in self.on_result:
            try:
                callback(task_id, worker_id, outcome, latency_ms)
            except Exception:
                pass

    def _udp_heartbeat_loop(self) -> None:
        """Receive UDP heartbeats from workers."""
        while self._running:
            try:
                data, _ = self._udp_server.recvfrom(4096)
                msg = decode_message(data)
                if msg.get("type") == MSG_HEARTBEAT:
                    self.health_tracker.record_heartbeat(msg["worker_id"])
            except socket.timeout:
                continue
            except (OSError, ValueError):
                if not self._running:
                    break

    def _dispatch_loop(self) -> None:
        """Assign pending tasks to available workers."""
        while self._running:
            # Respect paused intake
            if self.remediation.intake_paused:
                time.sleep(self.dispatch_interval)
                continue

            worker_id = self._pick_worker()
            if worker_id is None:
                time.sleep(self.dispatch_interval)
                continue

            task = self.task_queue.claim_next(worker_id)
            if task is None:
                time.sleep(self.dispatch_interval)
                continue

            task_id = task["task_id"]
            payload = task.get("payload", {})
            if payload.get("kind") == "webhook_delivery":
                payload = dict(payload)
                payload["attempt"] = int(task.get("retries", 0)) + 1

            with self._worker_lock:
                sock = self._worker_socks.get(worker_id)
            if sock is None:
                self.task_queue.release_claim(task_id, worker_id)
                time.sleep(self.dispatch_interval)
                continue

            with self._task_owner_lock:
                self._task_owner[task_id] = worker_id
            try:
                send_message(sock, {
                    "type": MSG_TASK_ASSIGN,
                    "task_id": task_id,
                    "payload": payload,
                })
            except OSError:
                with self._task_owner_lock:
                    self._task_owner.pop(task_id, None)
                self.task_queue.release_claim(task_id, worker_id)
                logger.warning("Failed to dispatch task %s to worker %s", task_id, worker_id)
                continue

            time.sleep(self.dispatch_interval)

    def _pick_worker(self) -> str | None:
        """Pick an available worker for task assignment.

        Skips drained workers and dead workers.
        Uses round-robin among alive, non-drained workers.
        """
        alive = self.health_tracker.get_alive_workers()
        drained = self.remediation.drained_workers
        with self._worker_lock:
            connected = set(self._worker_socks.keys())
        with self._task_owner_lock:
            busy = set(self._task_owner.values())
        available = sorted(
            worker_id
            for worker_id in alive
            if worker_id not in drained
            and worker_id in connected
            and worker_id not in busy
        )
        if not available:
            return None

        # True round-robin across available workers
        idx = self._rr_index % len(available)
        self._rr_index += 1
        return available[idx]

    def _health_check_loop(self) -> None:
        """Periodically check for dead workers and reclaim their tasks."""
        while self._running:
            time.sleep(self.health_check_interval)
            dead = self.health_tracker.get_dead_workers()
            for worker_id in dead:
                reclaimed = self.task_queue.reclaim_tasks(worker_id)
                if reclaimed:
                    logger.info(json.dumps({
                        "event": "tasks_reclaimed",
                        "worker_id": worker_id,
                        "task_ids": reclaimed,
                    }))
                with self._task_owner_lock:
                    owned_by_dead_worker = [
                        task_id
                        for task_id, owner in self._task_owner.items()
                        if owner == worker_id
                    ]
                    for task_id in owned_by_dead_worker:
                        self._task_owner.pop(task_id, None)
                with self._worker_lock:
                    sock = self._worker_socks.pop(worker_id, None)
                    if sock:
                        try:
                            sock.close()
                        except OSError:
                            pass
                self.health_tracker.remove_worker(worker_id)

    def _slo_evaluation_loop(self) -> None:
        """Periodically evaluate SLOs and trigger remediation if needed."""
        while self._running:
            time.sleep(self._slo_eval_interval)
            if not self._slo_enabled:
                continue

            status = self.slo_engine.evaluate()

            logger.info(json.dumps({
                "event": "slo_evaluation",
                "success_rate_sli": round(status.success_rate_sli, 4),
                "p99_latency_sli": round(status.p99_latency_sli, 2),
                "success_rate_budget_remaining": round(status.success_rate_budget_remaining, 4),
                "latency_budget_remaining": round(status.latency_budget_remaining, 4),
                "violations": status.violations,
                "recommended_actions": status.recommended_actions,
            }))

            if status.violations:
                worker_states = self.health_tracker.current_states()
                actions = self.slo_engine.recommend_actions(
                    status, worker_states,
                    drained_workers=self.remediation.drained_workers,
                )
                if actions:
                    executed = self.remediation.execute(
                        actions,
                        reason=",".join(status.violations),
                    )
                    for record in executed:
                        logger.info(json.dumps({
                            "event": "slo_remediation",
                            "timestamp": record["timestamp"],
                            "action": record["action"],
                            "reason": record["reason"],
                        }))
            else:
                # Check if we can resume intake
                if self.remediation.intake_paused:
                    executed = self.remediation.execute(
                        ["resume_intake"],
                        reason="slo_recovered",
                    )
                    for record in executed:
                        logger.info(json.dumps({
                            "event": "slo_remediation",
                            "timestamp": record["timestamp"],
                            "action": record["action"],
                            "reason": record["reason"],
                        }))
