"""Worker node that connects to the manager, executes tasks, and sends heartbeats."""

import json
import logging
import socket
import threading
import time
from typing import Any

from common.protocol import (
    MSG_HEARTBEAT,
    MSG_REGISTER,
    MSG_SHUTDOWN,
    MSG_TASK_ASSIGN,
    MSG_TASK_RESULT,
    encode_message,
    recv_message,
    send_message,
)
from delivery.endpoint_registry import EndpointRegistry
from delivery.http_client import WebhookDeliveryHandler

logger = logging.getLogger(__name__)


class Worker:
    """Worker process that receives tasks from the manager and executes them.

    Connects to the manager via TCP and sends periodic heartbeats via UDP.
    Tasks are simulated by sleeping for a duration specified in the payload.
    """

    def __init__(
        self,
        worker_id: str,
        manager_host: str = "127.0.0.1",
        manager_tcp_port: int = 9000,
        manager_udp_port: int = 9001,
        heartbeat_interval: float = 1.0,
        endpoint_registry: EndpointRegistry | None = None,
    ) -> None:
        self.worker_id = worker_id
        self.manager_host = manager_host
        self.manager_tcp_port = manager_tcp_port
        self.manager_udp_port = manager_udp_port
        self.heartbeat_interval = heartbeat_interval
        self._webhook_handler = (
            WebhookDeliveryHandler(endpoint_registry) if endpoint_registry else None
        )

        self._running = False
        self._tcp_sock: socket.socket | None = None
        self._udp_sock: socket.socket | None = None
        self._threads: list[threading.Thread] = []

        # Controllable degradation for demo/testing
        self._degraded = False
        self._degradation_factor = 1.0  # multiplier for task duration

    def start(self) -> None:
        """Connect to manager and begin processing tasks."""
        self._running = True

        # TCP connection
        self._tcp_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._tcp_sock.connect((self.manager_host, self.manager_tcp_port))

        # UDP socket for heartbeats
        self._udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

        # Register with manager
        send_message(self._tcp_sock, {
            "type": MSG_REGISTER,
            "worker_id": self.worker_id,
        })

        # Start heartbeat thread
        hb_thread = threading.Thread(target=self._heartbeat_loop, daemon=True)
        hb_thread.start()
        self._threads.append(hb_thread)

        # Start task processing thread
        task_thread = threading.Thread(target=self._task_loop, daemon=True)
        task_thread.start()
        self._threads.append(task_thread)

    def stop(self) -> None:
        """Gracefully shut down the worker."""
        self._running = False
        if self._tcp_sock:
            try:
                self._tcp_sock.close()
            except OSError:
                pass
        if self._udp_sock:
            try:
                self._udp_sock.close()
            except OSError:
                pass

    def degrade(self, factor: float = 5.0) -> None:
        """Enable degraded mode -- tasks take factor times longer."""
        self._degraded = True
        self._degradation_factor = factor
        logger.info(json.dumps({
            "event": "worker_degraded",
            "worker_id": self.worker_id,
            "factor": factor,
        }))

    def restore(self) -> None:
        """Restore normal operation."""
        self._degraded = False
        self._degradation_factor = 1.0

    def _heartbeat_loop(self) -> None:
        """Send periodic heartbeats over UDP."""
        while self._running:
            try:
                msg = encode_message({
                    "type": MSG_HEARTBEAT,
                    "worker_id": self.worker_id,
                    "timestamp": time.time(),
                })
                if self._udp_sock:
                    self._udp_sock.sendto(
                        msg, (self.manager_host, self.manager_udp_port)
                    )
            except OSError:
                if not self._running:
                    break
            time.sleep(self.heartbeat_interval)

    def _task_loop(self) -> None:
        """Receive and execute tasks from the manager."""
        while self._running:
            try:
                msg = recv_message(self._tcp_sock)
                if msg is None:
                    break
                if msg.get("type") == MSG_TASK_ASSIGN:
                    self._execute_task(msg)
                elif msg.get("type") == MSG_SHUTDOWN:
                    break
            except (OSError, ValueError):
                if not self._running:
                    break
                logger.exception("Error in task loop for worker %s", self.worker_id)
                break
        self._running = False

    def _execute_task(self, msg: dict[str, Any]) -> None:
        """Execute a task and report the result."""
        task_id = msg["task_id"]
        payload = msg.get("payload", {})
        if payload.get("kind") == "webhook_delivery":
            self._execute_webhook_task(task_id, payload)
            return
        duration_ms = payload.get("duration_ms", 100)
        fail = payload.get("fail", False)

        start = time.time()

        actual_duration = duration_ms / 1000.0
        if self._degraded:
            actual_duration *= self._degradation_factor

        time.sleep(actual_duration)

        latency_ms = (time.time() - start) * 1000.0
        success = not fail

        try:
            send_message(self._tcp_sock, {
                "type": MSG_TASK_RESULT,
                "task_id": task_id,
                "worker_id": self.worker_id,
                "status": "success" if success else "failure",
                "latency_ms": latency_ms,
            })
        except OSError:
            logger.error("Failed to send result for task %s", task_id)

    def _execute_webhook_task(self, task_id: str, payload: dict[str, Any]) -> None:
        """Execute a registered webhook task and report a structured attempt."""
        started = time.perf_counter()
        if self._degraded:
            time.sleep(0.2 * self._degradation_factor)
        if not self._running:
            return
        if self._webhook_handler is None:
            result = {
                "outcome": "permanent_failure",
                "latency_ms": (time.perf_counter() - started) * 1000.0,
                "error_class": "endpoint_registry_unavailable",
            }
        else:
            delivered = self._webhook_handler.deliver(payload)
            result = {
                "outcome": delivered.outcome,
                "latency_ms": (time.perf_counter() - started) * 1000.0,
                "http_status": delivered.http_status,
                "error_class": delivered.error_class,
                "receipt_id": delivered.receipt_id,
                "duplicate": delivered.duplicate,
            }
        try:
            send_message(
                self._tcp_sock,
                {
                    "type": MSG_TASK_RESULT,
                    "kind": "webhook_delivery",
                    "task_id": task_id,
                    "delivery_id": payload["delivery_id"],
                    "attempt": payload["attempt"],
                    "worker_id": self.worker_id,
                    **result,
                },
            )
        except OSError:
            logger.error("Failed to send webhook result for task %s", task_id)

    @property
    def running(self) -> bool:
        return self._running
