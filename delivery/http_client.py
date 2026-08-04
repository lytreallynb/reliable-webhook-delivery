"""Bounded outbound HTTP execution for registered webhook deliveries."""

from dataclasses import dataclass
import time
from typing import Any

import httpx

from delivery.endpoint_registry import EndpointRegistry


@dataclass(frozen=True)
class DeliveryResult:
    outcome: str
    latency_ms: float
    http_status: int | None = None
    error_class: str | None = None
    receipt_id: str | None = None
    duplicate: bool = False


def classify_http_status(status_code: int) -> tuple[str, str | None]:
    if 200 <= status_code <= 299:
        return "success", None
    if status_code in {408, 425, 429}:
        return "retryable_failure", "downstream_pressure"
    if 500 <= status_code <= 599:
        return "retryable_failure", "downstream_5xx"
    if 300 <= status_code <= 399:
        return "permanent_failure", "redirect_blocked"
    if status_code == 409:
        return "permanent_failure", "idempotency_conflict"
    return "permanent_failure", "downstream_4xx"


class WebhookDeliveryHandler:
    """Execute one webhook delivery against a registered local endpoint."""

    def __init__(self, registry: EndpointRegistry) -> None:
        self._registry = registry

    def deliver(self, task: dict[str, Any]) -> DeliveryResult:
        endpoint = self._registry.resolve(task["endpoint_key"])
        envelope = {
            "event_id": task["event_id"],
            "event_type": task["event_type"],
            "payload": task["payload"],
        }
        start = time.perf_counter()
        try:
            with httpx.Client(follow_redirects=False) as client:
                response = client.post(
                    endpoint.url,
                    json=envelope,
                    headers={
                        "Idempotency-Key": task["idempotency_key"],
                        "X-Payload-SHA256": task["payload_sha256"],
                    },
                    timeout=endpoint.timeout_ms / 1000.0,
                )
            latency_ms = (time.perf_counter() - start) * 1000.0
            outcome, error_class = classify_http_status(response.status_code)
            body: dict[str, Any] = {}
            if response.headers.get("content-type", "").startswith("application/json"):
                try:
                    parsed = response.json()
                    if isinstance(parsed, dict):
                        body = parsed
                except ValueError:
                    body = {}
            return DeliveryResult(
                outcome=outcome,
                latency_ms=latency_ms,
                http_status=response.status_code,
                error_class=error_class,
                receipt_id=body.get("receipt_id"),
                duplicate=bool(body.get("duplicate", False)),
            )
        except httpx.TransportError as exc:
            return DeliveryResult(
                outcome="retryable_failure",
                latency_ms=(time.perf_counter() - start) * 1000.0,
                error_class=type(exc).__name__,
            )
