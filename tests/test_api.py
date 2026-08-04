"""Tests for the thin FastAPI delivery boundary."""

from fastapi.testclient import TestClient

from api.app import create_app
from delivery.endpoint_registry import EndpointConfig, EndpointRegistry
from manager.manager import Manager


def make_manager() -> Manager:
    registry = EndpointRegistry(
        [EndpointConfig("sink", "http://127.0.0.1:9999/webhook")]
    )
    return Manager(endpoint_registry=registry, retry_delays=(0.0,))


def test_delivery_submission_and_status_api() -> None:
    manager = make_manager()
    client = TestClient(create_app(manager))
    request = {
        "event_id": "evt-api-1",
        "event_type": "invoice.paid",
        "endpoint_key": "sink",
        "payload": {"invoice_id": "inv-1"},
    }
    created = client.post("/v1/deliveries", json=request)
    assert created.status_code == 202
    replay = client.post("/v1/deliveries", json=request)
    assert replay.status_code == 200
    delivery_id = created.json()["delivery_id"]
    status = client.get(f"/v1/deliveries/{delivery_id}")
    assert status.status_code == 200
    assert status.json()["status"] == "pending"
    assert status.json()["attempt_history"] == []
    manager.stop()


def test_delivery_submission_rejects_unknown_endpoint() -> None:
    manager = make_manager()
    client = TestClient(create_app(manager))
    response = client.post(
        "/v1/deliveries",
        json={
            "event_id": "evt-api-2",
            "event_type": "account.updated",
            "endpoint_key": "arbitrary-url-is-not-accepted",
            "payload": {},
        },
    )
    assert response.status_code == 400
    manager.stop()
