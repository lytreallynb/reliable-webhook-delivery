"""Data helpers for webhook delivery records."""

import hashlib
import json
from typing import Any


def canonical_json(value: dict[str, Any]) -> str:
    """Return stable JSON for hashing and persistence."""
    try:
        return json.dumps(value, sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError) as exc:
        raise ValueError("Delivery payload must be JSON serializable") from exc


def payload_sha256(value: dict[str, Any]) -> str:
    """Hash a delivery payload using its canonical JSON representation."""
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def make_idempotency_key(endpoint_key: str, event_id: str) -> str:
    """Build the stable producer and receiver idempotency key."""
    return f"{endpoint_key}:{event_id}"
