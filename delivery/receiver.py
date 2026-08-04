"""Local idempotent webhook receiver with deterministic failure injection."""

from dataclasses import dataclass
import hashlib
import json
import threading
import time
from typing import Any
import uuid

from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse
import uvicorn


@dataclass(frozen=True)
class ReceiverResult:
    status_code: int
    body: dict[str, Any]
    delay_after_commit_ms: int = 0


class ReceiptStore:
    """In-memory receiver ledger used only by the local deterministic demo."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._receipts: dict[str, dict[str, Any]] = {}
        self._failure_plans: dict[str, list[str]] = {}
        self._calls: dict[str, int] = {}

    def set_failure_plan(self, event_id: str, actions: list[str]) -> None:
        with self._lock:
            self._failure_plans[event_id] = list(actions)

    def process(
        self,
        event: dict[str, Any],
        idempotency_key: str,
        claimed_hash: str,
    ) -> ReceiverResult:
        event_id = str(event.get("event_id", ""))
        actual_hash = hashlib.sha256(
            json.dumps(
                event.get("payload", {}), sort_keys=True, separators=(",", ":")
            ).encode("utf-8")
        ).hexdigest()
        if actual_hash != claimed_hash:
            return ReceiverResult(400, {"error": "payload_hash_mismatch"})
        with self._lock:
            self._calls[event_id] = self._calls.get(event_id, 0) + 1
            existing = self._receipts.get(idempotency_key)
            if existing:
                if existing["payload_sha256"] != claimed_hash:
                    return ReceiverResult(409, {"error": "idempotency_conflict"})
                return ReceiverResult(
                    200,
                    {"receipt_id": existing["receipt_id"], "duplicate": True},
                )
            plan = self._failure_plans.get(event_id, [])
            action = plan.pop(0) if plan else "success"
            if action == "http_500":
                return ReceiverResult(500, {"error": "injected_500"})
            if action == "http_429":
                return ReceiverResult(429, {"error": "injected_429"})
            if action == "http_422":
                return ReceiverResult(422, {"error": "injected_422"})
            receipt = {
                "receipt_id": str(uuid.uuid4()),
                "payload_sha256": claimed_hash,
            }
            self._receipts[idempotency_key] = receipt
            if action.startswith("slow_"):
                delay = int(action.split("_", 1)[1])
                return ReceiverResult(
                    200, {"receipt_id": receipt["receipt_id"]}, delay
                )
            if action == "commit_timeout":
                return ReceiverResult(
                    200, {"receipt_id": receipt["receipt_id"]}, 1_000
                )
            return ReceiverResult(200, {"receipt_id": receipt["receipt_id"]})

    def call_count(self, event_id: str) -> int:
        with self._lock:
            return self._calls.get(event_id, 0)

    def side_effect_count(self) -> int:
        with self._lock:
            return len(self._receipts)


def create_receiver_app(store: ReceiptStore) -> FastAPI:
    app = FastAPI(title="Local Idempotent Webhook Receiver")

    @app.post("/webhook")
    def receive(
        event: dict[str, Any],
        idempotency_key: str = Header(alias="Idempotency-Key"),
        payload_hash: str = Header(alias="X-Payload-SHA256"),
    ) -> JSONResponse:
        result = store.process(event, idempotency_key, payload_hash)
        if result.delay_after_commit_ms:
            time.sleep(result.delay_after_commit_ms / 1000.0)
        return JSONResponse(status_code=result.status_code, content=result.body)

    return app


class LocalReceiverServer:
    """Run the local receiver on a background Uvicorn thread."""

    def __init__(self, port: int, store: ReceiptStore) -> None:
        config = uvicorn.Config(
            create_receiver_app(store),
            host="127.0.0.1",
            port=port,
            log_level="warning",
        )
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._server.run, daemon=True)

    def start(self) -> None:
        self._thread.start()
        deadline = time.time() + 5.0
        while not self._server.started and time.time() < deadline:
            time.sleep(0.01)
        if not self._server.started:
            raise RuntimeError("Local receiver failed to start")

    def stop(self) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=5.0)
