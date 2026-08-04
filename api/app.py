"""Thin FastAPI control API for webhook delivery jobs."""

from typing import Any

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from delivery.repository import IdempotencyConflict
from manager.manager import Manager


class DeliveryRequest(BaseModel):
    event_id: str = Field(min_length=1, max_length=200)
    event_type: str = Field(min_length=1, max_length=200)
    endpoint_key: str = Field(min_length=1, max_length=100)
    payload: dict[str, Any]


def create_app(manager: Manager) -> FastAPI:
    app = FastAPI(title="Reliable Webhook Delivery Platform")

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "alive"}

    @app.post("/v1/deliveries")
    def create_delivery(request: DeliveryRequest) -> JSONResponse:
        try:
            delivery, created = manager.submit_delivery(
                event_id=request.event_id,
                event_type=request.event_type,
                endpoint_key=request.endpoint_key,
                payload=request.payload,
            )
        except KeyError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except IdempotencyConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return JSONResponse(status_code=202 if created else 200, content=delivery)

    @app.get("/v1/deliveries/{delivery_id}")
    def get_delivery(delivery_id: str) -> dict[str, Any]:
        delivery = manager.delivery_repository.get(delivery_id)
        if delivery is None:
            raise HTTPException(status_code=404, detail="Delivery not found")
        delivery["attempt_history"] = manager.delivery_repository.attempts(delivery_id)
        return delivery

    @app.get("/v1/deliveries")
    def list_deliveries(
        status: str = Query(default="dead_lettered"),
    ) -> list[dict[str, Any]]:
        allowed = {
            "pending",
            "retry_scheduled",
            "delivered",
            "dead_lettered",
        }
        if status not in allowed:
            raise HTTPException(status_code=422, detail="Unsupported status filter")
        return manager.delivery_repository.list_by_status(status)

    return app
