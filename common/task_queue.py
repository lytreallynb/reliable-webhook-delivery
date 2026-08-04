"""Persistent task queue backed by SQLite."""

import json
import sqlite3
import threading
import time
from typing import Any


class TaskQueue:
    """Thread-safe persistent task queue using SQLite.

    Task states: pending -> assigned -> completed | failed | dead_lettered
    """

    def __init__(self, db_path: str = ":memory:") -> None:
        self._db_path = db_path
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._create_table()

    def _create_table(self) -> None:
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS tasks (
                task_id TEXT PRIMARY KEY,
                payload TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                worker_id TEXT,
                created_at REAL,
                assigned_at REAL,
                completed_at REAL,
                retries INTEGER DEFAULT 0,
                max_retries INTEGER DEFAULT 2,
                next_attempt_at REAL,
                last_error TEXT
            )
        """)
        columns = {
            row[1] for row in self._conn.execute("PRAGMA table_info(tasks)").fetchall()
        }
        if "next_attempt_at" not in columns:
            self._conn.execute("ALTER TABLE tasks ADD COLUMN next_attempt_at REAL")
        if "last_error" not in columns:
            self._conn.execute("ALTER TABLE tasks ADD COLUMN last_error TEXT")
        self._conn.commit()

    @staticmethod
    def _serialize_payload(payload: dict[str, Any] | None) -> str:
        """Serialize a task payload as strict, deterministic JSON."""
        try:
            return json.dumps(payload or {}, sort_keys=True, separators=(",", ":"))
        except (TypeError, ValueError) as exc:
            raise ValueError("Task payload must be JSON serializable") from exc

    @staticmethod
    def _decode_row(row: sqlite3.Row) -> dict[str, Any]:
        result = dict(row)
        try:
            payload = json.loads(result.get("payload") or "{}")
        except (TypeError, json.JSONDecodeError) as exc:
            raise ValueError("Stored task payload is not valid JSON") from exc
        if not isinstance(payload, dict):
            raise ValueError("Stored task payload must be a JSON object")
        result["payload"] = payload
        return result

    def enqueue(
        self,
        task_id: str,
        payload: dict[str, Any] | None = None,
        max_retries: int = 2,
    ) -> None:
        """Add a task to the queue."""
        if max_retries < 0:
            raise ValueError("max_retries must be non-negative")
        encoded = self._serialize_payload(payload)
        with self._lock:
            self._conn.execute(
                """INSERT INTO tasks
                   (task_id, payload, status, created_at, max_retries)
                   VALUES (?, ?, 'pending', ?, ?)""",
                (task_id, encoded, time.time(), max_retries),
            )
            self._conn.commit()

    def dequeue(self) -> dict[str, Any] | None:
        """Get the next pending task without changing its status.

        Returns task dict or None if no pending tasks.
        """
        with self._lock:
            row = self._conn.execute(
                """SELECT * FROM tasks
                   WHERE status = 'pending'
                      OR (status = 'retry_scheduled' AND next_attempt_at <= ?)
                   ORDER BY created_at LIMIT 1""",
                (time.time(),),
            ).fetchone()
            if row is None:
                return None
            return self._decode_row(row)

    def claim_next(self, worker_id: str) -> dict[str, Any] | None:
        """Atomically claim the oldest eligible task for a worker."""
        now = time.time()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    """SELECT * FROM tasks
                       WHERE status = 'pending'
                          OR (status = 'retry_scheduled' AND next_attempt_at <= ?)
                       ORDER BY created_at LIMIT 1""",
                    (now,),
                ).fetchone()
                if row is None:
                    self._conn.commit()
                    return None
                updated = self._conn.execute(
                    """UPDATE tasks
                       SET status = 'assigned', worker_id = ?, assigned_at = ?,
                           next_attempt_at = NULL
                       WHERE task_id = ? AND status IN ('pending', 'retry_scheduled')""",
                    (worker_id, now, row["task_id"]),
                )
                if updated.rowcount != 1:
                    self._conn.rollback()
                    return None
                claimed = self._conn.execute(
                    "SELECT * FROM tasks WHERE task_id = ?", (row["task_id"],)
                ).fetchone()
                self._conn.commit()
                return self._decode_row(claimed)
            except Exception:
                self._conn.rollback()
                raise

    def assign(self, task_id: str, worker_id: str) -> None:
        """Mark a task as assigned to a worker."""
        with self._lock:
            updated = self._conn.execute(
                """UPDATE tasks SET status = 'assigned', worker_id = ?, assigned_at = ?
                   WHERE task_id = ? AND status IN ('pending', 'retry_scheduled')""",
                (worker_id, time.time(), task_id),
            )
            if updated.rowcount != 1:
                raise ValueError(f"Task {task_id} is not assignable")
            self._conn.commit()

    def release_claim(self, task_id: str, worker_id: str) -> None:
        """Return a claimed task to pending when dispatch fails before send."""
        with self._lock:
            self._conn.execute(
                """UPDATE tasks SET status = 'pending', worker_id = NULL, assigned_at = NULL
                   WHERE task_id = ? AND worker_id = ? AND status = 'assigned'""",
                (task_id, worker_id),
            )
            self._conn.commit()

    def complete(
        self,
        task_id: str,
        status: str = "completed",
        *,
        expected_worker_id: str | None = None,
    ) -> None:
        """Mark a task as completed or failed."""
        if status not in {"completed", "failed"}:
            raise ValueError(f"Unsupported terminal task status: {status}")
        with self._lock:
            if expected_worker_id is None:
                updated = self._conn.execute(
                    """UPDATE tasks SET status = ?, completed_at = ?
                       WHERE task_id = ?
                         AND status NOT IN ('completed', 'failed', 'dead_lettered')""",
                    (status, time.time(), task_id),
                )
            else:
                updated = self._conn.execute(
                    """UPDATE tasks SET status = ?, completed_at = ?
                       WHERE task_id = ? AND status = 'assigned' AND worker_id = ?""",
                    (status, time.time(), task_id, expected_worker_id),
                )
            if updated.rowcount != 1:
                raise ValueError(f"Task {task_id} is already terminal or missing")
            self._conn.commit()

    def reclaim_tasks(self, worker_id: str) -> list[str]:
        """Move all assigned tasks for a dead worker back to pending or dead-letter them.

        Returns list of reclaimed task IDs.
        """
        with self._lock:
            rows = self._conn.execute(
                "SELECT task_id, retries, max_retries FROM tasks WHERE worker_id = ? AND status = 'assigned'",
                (worker_id,),
            ).fetchall()
            reclaimed = []
            for row in rows:
                if row["retries"] < row["max_retries"]:
                    self._conn.execute(
                        """UPDATE tasks
                           SET status = 'pending', worker_id = NULL, assigned_at = NULL,
                               retries = retries + 1
                           WHERE task_id = ?""",
                        (row["task_id"],),
                    )
                    reclaimed.append(row["task_id"])
                else:
                    self._conn.execute(
                        "UPDATE tasks SET status = 'dead_lettered', completed_at = ? WHERE task_id = ?",
                        (time.time(), row["task_id"]),
                    )
            self._conn.commit()
            return reclaimed

    def dead_letter(
        self, task_id: str, *, expected_worker_id: str | None = None
    ) -> None:
        """Move a task to the dead letter state."""
        with self._lock:
            if expected_worker_id is None:
                updated = self._conn.execute(
                    """UPDATE tasks SET status = 'dead_lettered', completed_at = ?
                       WHERE task_id = ?""",
                    (time.time(), task_id),
                )
            else:
                updated = self._conn.execute(
                    """UPDATE tasks SET status = 'dead_lettered', completed_at = ?
                       WHERE task_id = ? AND status = 'assigned' AND worker_id = ?""",
                    (time.time(), task_id, expected_worker_id),
                )
            if updated.rowcount != 1:
                raise ValueError(f"Task {task_id} is not owned by the expected worker")
            self._conn.commit()

    def schedule_retry(
        self,
        task_id: str,
        error: str,
        delay_seconds: float,
        *,
        expected_worker_id: str | None = None,
    ) -> str:
        """Schedule a retry or dead-letter a task whose retry budget is exhausted."""
        if delay_seconds < 0:
            raise ValueError("delay_seconds must be non-negative")
        with self._lock:
            row = self._conn.execute(
                """SELECT retries, max_retries, status, worker_id
                   FROM tasks WHERE task_id = ?""",
                (task_id,),
            ).fetchone()
            if row is None:
                raise ValueError(f"Unknown task: {task_id}")
            if expected_worker_id is not None and (
                row["status"] != "assigned"
                or row["worker_id"] != expected_worker_id
            ):
                raise ValueError(f"Task {task_id} is not owned by the expected worker")
            now = time.time()
            if row["retries"] < row["max_retries"]:
                self._conn.execute(
                    """UPDATE tasks
                       SET status = 'retry_scheduled', worker_id = NULL,
                           assigned_at = NULL, retries = retries + 1,
                           next_attempt_at = ?, last_error = ?
                       WHERE task_id = ?""",
                    (now + delay_seconds, error, task_id),
                )
                state = "retry_scheduled"
            else:
                self._conn.execute(
                    """UPDATE tasks
                       SET status = 'dead_lettered', completed_at = ?, last_error = ?
                       WHERE task_id = ?""",
                    (now, error, task_id),
                )
                state = "dead_lettered"
            self._conn.commit()
            return state

    def get_task(self, task_id: str) -> dict[str, Any] | None:
        """Get a specific task by ID."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM tasks WHERE task_id = ?", (task_id,)
            ).fetchone()
            return self._decode_row(row) if row else None

    def get_stats(self) -> dict[str, int]:
        """Get counts by status."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT status, COUNT(*) as count FROM tasks GROUP BY status"
            ).fetchall()
            stats = {
                "pending": 0,
                "retry_scheduled": 0,
                "assigned": 0,
                "completed": 0,
                "failed": 0,
                "dead_lettered": 0,
            }
            for row in rows:
                stats[row["status"]] = row["count"]
            stats["total"] = sum(stats.values())
            return stats

    def all_done(self) -> bool:
        """Return True if no tasks are pending or assigned."""
        with self._lock:
            row = self._conn.execute(
                """SELECT COUNT(*) as count FROM tasks
                   WHERE status IN ('pending', 'retry_scheduled', 'assigned')"""
            ).fetchone()
            return row["count"] == 0

    def pending_count(self) -> int:
        """Count of pending tasks."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) as count FROM tasks WHERE status = 'pending'"
            ).fetchone()
            return row["count"]

    def assigned_count(self) -> int:
        """Count of assigned tasks."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) as count FROM tasks WHERE status = 'assigned'"
            ).fetchone()
            return row["count"]

    def completed_count(self) -> int:
        """Count of completed tasks."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) as count FROM tasks WHERE status = 'completed'"
            ).fetchone()
            return row["count"]

    def failed_count(self) -> int:
        """Count of failed tasks."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) as count FROM tasks WHERE status = 'failed'"
            ).fetchone()
            return row["count"]

    def dead_letter_count(self) -> int:
        """Count of dead-lettered tasks."""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) as count FROM tasks WHERE status = 'dead_lettered'"
            ).fetchone()
            return row["count"]

    def get_all_tasks(self) -> list[dict[str, Any]]:
        """Get all tasks."""
        with self._lock:
            rows = self._conn.execute("SELECT * FROM tasks ORDER BY created_at").fetchall()
            return [self._decode_row(r) for r in rows]

    def close(self) -> None:
        """Close the database connection."""
        self._conn.close()
