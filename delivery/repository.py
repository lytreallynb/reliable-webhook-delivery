"""SQLite delivery, attempt, and status ledgers."""

import json
import sqlite3
import threading
import time
from typing import Any
import uuid

from delivery.models import canonical_json, make_idempotency_key, payload_sha256


class IdempotencyConflict(ValueError):
    """Raised when one producer identity is reused with a different payload."""


class DeliveryRepository:
    """Persist delivery lifecycle and HTTP attempt records."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._create_tables()

    def _create_tables(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS deliveries (
                delivery_id TEXT PRIMARY KEY,
                event_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                endpoint_key TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                payload_sha256 TEXT NOT NULL,
                idempotency_key TEXT NOT NULL UNIQUE,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_http_status INTEGER,
                last_error_class TEXT,
                next_attempt_at REAL,
                receipt_id TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                UNIQUE(endpoint_key, event_id)
            );
            CREATE TABLE IF NOT EXISTS delivery_attempts (
                attempt_id INTEGER PRIMARY KEY AUTOINCREMENT,
                delivery_id TEXT NOT NULL,
                attempt INTEGER NOT NULL,
                worker_id TEXT NOT NULL,
                outcome TEXT NOT NULL,
                http_status INTEGER,
                error_class TEXT,
                latency_ms REAL NOT NULL,
                receiver_duplicate INTEGER NOT NULL DEFAULT 0,
                duplicate_effect INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL,
                UNIQUE(delivery_id, attempt),
                FOREIGN KEY(delivery_id) REFERENCES deliveries(delivery_id)
            );
            """
        )
        attempt_columns = {
            row[1]
            for row in self._conn.execute(
                "PRAGMA table_info(delivery_attempts)"
            ).fetchall()
        }
        if "receiver_duplicate" not in attempt_columns:
            self._conn.execute(
                """ALTER TABLE delivery_attempts
                   ADD COLUMN receiver_duplicate INTEGER NOT NULL DEFAULT 0"""
            )
        self._conn.commit()

    @staticmethod
    def _decode_delivery(row: sqlite3.Row) -> dict[str, Any]:
        result = dict(row)
        result["payload"] = json.loads(result.pop("payload_json"))
        return result

    def create_or_get(
        self,
        event_id: str,
        event_type: str,
        endpoint_key: str,
        payload: dict[str, Any],
    ) -> tuple[dict[str, Any], bool]:
        """Create one delivery or return an idempotent existing record."""
        if not event_id or not event_type or not endpoint_key:
            raise ValueError("event_id, event_type, and endpoint_key are required")
        encoded = canonical_json(payload)
        digest = payload_sha256(payload)
        key = make_idempotency_key(endpoint_key, event_id)
        now = time.time()
        with self._lock:
            existing = self._conn.execute(
                """SELECT * FROM deliveries
                   WHERE endpoint_key = ? AND event_id = ?""",
                (endpoint_key, event_id),
            ).fetchone()
            if existing is not None:
                if existing["payload_sha256"] != digest:
                    raise IdempotencyConflict(
                        "The event identity already exists with a different payload"
                    )
                return self._decode_delivery(existing), False
            delivery_id = str(uuid.uuid4())
            self._conn.execute(
                """INSERT INTO deliveries
                   (delivery_id, event_id, event_type, endpoint_key, payload_json,
                    payload_sha256, idempotency_key, status, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)""",
                (
                    delivery_id,
                    event_id,
                    event_type,
                    endpoint_key,
                    encoded,
                    digest,
                    key,
                    now,
                    now,
                ),
            )
            self._conn.commit()
            created = self._conn.execute(
                "SELECT * FROM deliveries WHERE delivery_id = ?", (delivery_id,)
            ).fetchone()
            return self._decode_delivery(created), True

    def record_attempt(
        self,
        delivery_id: str,
        attempt: int,
        worker_id: str,
        outcome: str,
        latency_ms: float,
        status: str,
        http_status: int | None = None,
        error_class: str | None = None,
        next_attempt_at: float | None = None,
        receipt_id: str | None = None,
        receiver_duplicate: bool = False,
        duplicate_effect: bool = False,
    ) -> None:
        now = time.time()
        with self._lock:
            self._conn.execute(
                """INSERT INTO delivery_attempts
                   (delivery_id, attempt, worker_id, outcome, http_status,
                    error_class, latency_ms, receiver_duplicate,
                    duplicate_effect, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    delivery_id,
                    attempt,
                    worker_id,
                    outcome,
                    http_status,
                    error_class,
                    latency_ms,
                    int(receiver_duplicate),
                    int(duplicate_effect),
                    now,
                ),
            )
            updated = self._conn.execute(
                """UPDATE deliveries
                   SET status = ?, attempts = attempts + 1,
                       last_http_status = ?, last_error_class = ?,
                       next_attempt_at = ?, receipt_id = COALESCE(?, receipt_id),
                       updated_at = ?
                   WHERE delivery_id = ?""",
                (
                    status,
                    http_status,
                    error_class,
                    next_attempt_at,
                    receipt_id,
                    now,
                    delivery_id,
                ),
            )
            if updated.rowcount != 1:
                self._conn.rollback()
                raise ValueError(f"Unknown delivery: {delivery_id}")
            self._conn.commit()

    def attempt_exists(self, delivery_id: str, attempt: int) -> bool:
        """Return whether an attempt number has already reached the ledger."""
        with self._lock:
            row = self._conn.execute(
                """SELECT 1 FROM delivery_attempts
                   WHERE delivery_id = ? AND attempt = ?""",
                (delivery_id, attempt),
            ).fetchone()
            return row is not None

    def get(self, delivery_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM deliveries WHERE delivery_id = ?", (delivery_id,)
            ).fetchone()
            return self._decode_delivery(row) if row else None

    def attempts(self, delivery_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """SELECT * FROM delivery_attempts
                   WHERE delivery_id = ? ORDER BY attempt""",
                (delivery_id,),
            ).fetchall()
            return [dict(row) for row in rows]

    def list_by_status(self, status: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM deliveries WHERE status = ? ORDER BY created_at",
                (status,),
            ).fetchall()
            return [self._decode_delivery(row) for row in rows]

    def list_all(self) -> list[dict[str, Any]]:
        """Return all delivery records in submission order."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM deliveries ORDER BY created_at"
            ).fetchall()
            return [self._decode_delivery(row) for row in rows]

    def all_attempts(self) -> list[dict[str, Any]]:
        """Return all attempt records in execution order."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM delivery_attempts ORDER BY created_at, attempt_id"
            ).fetchall()
            return [dict(row) for row in rows]

    def summary(self) -> dict[str, int]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT status, COUNT(*) AS count FROM deliveries GROUP BY status"
            ).fetchall()
            result = {row["status"]: row["count"] for row in rows}
            result["total"] = sum(result.values())
            result["attempts"] = self._conn.execute(
                "SELECT COUNT(*) FROM delivery_attempts"
            ).fetchone()[0]
            result["duplicate_effects"] = self._conn.execute(
                "SELECT COALESCE(SUM(duplicate_effect), 0) FROM delivery_attempts"
            ).fetchone()[0]
            result["duplicate_attempts"] = self._conn.execute(
                "SELECT COALESCE(SUM(receiver_duplicate), 0) FROM delivery_attempts"
            ).fetchone()[0]
            return result

    def close(self) -> None:
        self._conn.close()
