"""Unit tests for delivery contracts and the local receiver."""

import pytest

from delivery.endpoint_registry import EndpointConfig, EndpointRegistry
from delivery.http_client import classify_http_status
from delivery.models import payload_sha256
from delivery.receiver import ReceiptStore
from delivery.repository import DeliveryRepository, IdempotencyConflict


def test_endpoint_registry_accepts_only_registered_loopback() -> None:
    registry = EndpointRegistry(
        [EndpointConfig("sink", "http://127.0.0.1:9999/webhook")]
    )
    assert registry.resolve("sink").timeout_ms == 750
    with pytest.raises(KeyError):
        registry.resolve("missing")
    with pytest.raises(ValueError, match="loopback"):
        EndpointRegistry([EndpointConfig("bad", "http://192.0.2.1/webhook")])


def test_repository_enforces_producer_idempotency() -> None:
    repository = DeliveryRepository()
    first, created = repository.create_or_get("evt-1", "invoice.paid", "sink", {"x": 1})
    replay, replay_created = repository.create_or_get(
        "evt-1", "invoice.paid", "sink", {"x": 1}
    )
    assert created is True
    assert replay_created is False
    assert replay["delivery_id"] == first["delivery_id"]
    with pytest.raises(IdempotencyConflict):
        repository.create_or_get("evt-1", "invoice.paid", "sink", {"x": 2})


def test_receiver_reuses_receipt_without_duplicate_side_effect() -> None:
    store = ReceiptStore()
    event = {"event_id": "evt-1", "event_type": "invoice.paid", "payload": {"x": 1}}
    digest = payload_sha256(event["payload"])
    first = store.process(event, "sink:evt-1", digest)
    replay = store.process(event, "sink:evt-1", digest)
    assert first.status_code == 200
    assert replay.status_code == 200
    assert replay.body["duplicate"] is True
    assert replay.body["receipt_id"] == first.body["receipt_id"]
    assert store.side_effect_count() == 1


def test_receiver_rejects_idempotency_key_reuse_with_a_different_hash() -> None:
    store = ReceiptStore()
    first = {
        "event_id": "evt-1",
        "event_type": "invoice.paid",
        "payload": {"x": 1},
    }
    changed = {**first, "payload": {"x": 2}}
    store.process(first, "sink:evt-1", payload_sha256(first["payload"]))
    conflict = store.process(
        changed, "sink:evt-1", payload_sha256(changed["payload"])
    )
    assert conflict.status_code == 409
    assert store.side_effect_count() == 1


@pytest.mark.parametrize(
    ("status_code", "outcome", "error_class"),
    [
        (200, "success", None),
        (204, "success", None),
        (302, "permanent_failure", "redirect_blocked"),
        (408, "retryable_failure", "downstream_pressure"),
        (422, "permanent_failure", "downstream_4xx"),
        (429, "retryable_failure", "downstream_pressure"),
        (500, "retryable_failure", "downstream_5xx"),
        (503, "retryable_failure", "downstream_5xx"),
    ],
)
def test_http_status_taxonomy(
    status_code: int, outcome: str, error_class: str | None
) -> None:
    assert classify_http_status(status_code) == (outcome, error_class)
