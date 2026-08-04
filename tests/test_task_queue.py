"""Tests for common/task_queue.py -- persistent task queue."""

import threading

import pytest

from common.task_queue import TaskQueue


class TestEnqueue:
    def test_enqueue_single_task(self) -> None:
        q = TaskQueue()
        q.enqueue("t1", {"duration_ms": 100})
        assert q.pending_count() == 1

    def test_enqueue_multiple_tasks(self) -> None:
        q = TaskQueue()
        for i in range(5):
            q.enqueue(f"t{i}", {"duration_ms": 100})
        assert q.pending_count() == 5

    def test_enqueue_duplicate_raises(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        with pytest.raises(Exception):
            q.enqueue("t1")

    def test_enqueue_with_none_payload(self) -> None:
        q = TaskQueue()
        q.enqueue("t1", None)
        task = q.dequeue()
        assert task is not None
        assert task["task_id"] == "t1"

    def test_payload_round_trips_as_strict_json(self) -> None:
        q = TaskQueue()
        payload = {"nested": {"ok": True}, "items": [1, 2, 3]}
        q.enqueue("t1", payload)
        assert q.dequeue()["payload"] == payload

    def test_non_json_payload_is_rejected(self) -> None:
        q = TaskQueue()
        with pytest.raises(ValueError, match="JSON serializable"):
            q.enqueue("t1", {"unsafe": object()})


class TestDequeue:
    def test_dequeue_returns_oldest_first(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.enqueue("t2")
        task = q.dequeue()
        assert task["task_id"] == "t1"

    def test_dequeue_empty_returns_none(self) -> None:
        q = TaskQueue()
        assert q.dequeue() is None

    def test_dequeue_does_not_change_status(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.dequeue()
        assert q.pending_count() == 1


class TestAssign:
    def test_assign_marks_task(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.assign("t1", "w1")
        assert q.pending_count() == 0
        assert q.assigned_count() == 1

    def test_assigned_task_not_dequeued(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.enqueue("t2")
        q.assign("t1", "w1")
        task = q.dequeue()
        assert task["task_id"] == "t2"

    def test_claim_next_is_atomic(self) -> None:
        q = TaskQueue()
        q.enqueue("t1", {"value": 1})
        barrier = threading.Barrier(3)
        claims: list[dict | None] = []

        def claim(worker_id: str) -> None:
            barrier.wait()
            claims.append(q.claim_next(worker_id))

        threads = [
            threading.Thread(target=claim, args=("w1",)),
            threading.Thread(target=claim, args=("w2",)),
        ]
        for thread in threads:
            thread.start()
        barrier.wait()
        for thread in threads:
            thread.join()

        claimed = [item for item in claims if item is not None]
        assert len(claimed) == 1
        assert claimed[0]["task_id"] == "t1"
        assert q.assigned_count() == 1

    def test_release_claim_returns_task_to_pending(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.claim_next("w1")
        q.release_claim("t1", "w1")
        assert q.pending_count() == 1


class TestComplete:
    def test_complete_task(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.assign("t1", "w1")
        q.complete("t1", "completed")
        assert q.completed_count() == 1
        assert q.assigned_count() == 0

    def test_fail_task(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.assign("t1", "w1")
        q.complete("t1", "failed")
        assert q.failed_count() == 1

    def test_expected_worker_guard_rejects_stale_completion(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.assign("t1", "current-worker")
        with pytest.raises(ValueError, match="terminal or missing"):
            q.complete("t1", expected_worker_id="stale-worker")
        assert q.assigned_count() == 1


class TestScheduledRetry:
    def test_retry_becomes_eligible_and_exhausts_to_dead_letter(self) -> None:
        q = TaskQueue()
        q.enqueue("t1", max_retries=1)
        q.assign("t1", "w1")
        state = q.schedule_retry(
            "t1", "downstream_5xx", 0.0, expected_worker_id="w1"
        )
        assert state == "retry_scheduled"
        retry = q.claim_next("w2")
        assert retry is not None
        assert retry["retries"] == 1
        state = q.schedule_retry(
            "t1", "downstream_5xx", 0.0, expected_worker_id="w2"
        )
        assert state == "dead_lettered"
        assert q.get_task("t1")["last_error"] == "downstream_5xx"

    def test_retry_guard_rejects_stale_worker(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.assign("t1", "current-worker")
        with pytest.raises(ValueError, match="expected worker"):
            q.schedule_retry(
                "t1", "timeout", 0.0, expected_worker_id="stale-worker"
            )
        assert q.assigned_count() == 1


class TestReclaim:
    def test_reclaim_reassigns_tasks_to_pending(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.enqueue("t2")
        q.assign("t1", "w1")
        q.assign("t2", "w1")
        reclaimed = q.reclaim_tasks("w1")
        assert len(reclaimed) == 2
        assert q.pending_count() == 2
        assert q.assigned_count() == 0

    def test_reclaim_dead_letters_after_max_retries(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.assign("t1", "w1")
        q.reclaim_tasks("w1")  # retry 1
        q.assign("t1", "w2")
        q.reclaim_tasks("w2")  # retry 2
        q.assign("t1", "w3")
        reclaimed = q.reclaim_tasks("w3")  # retry 3 -- exceeds max_retries=2
        assert len(reclaimed) == 0
        assert q.dead_letter_count() == 1

    def test_reclaim_only_affects_assigned_tasks(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.enqueue("t2")
        q.assign("t1", "w1")
        # t2 is still pending
        reclaimed = q.reclaim_tasks("w1")
        assert reclaimed == ["t1"]
        assert q.pending_count() == 2

    def test_reclaim_no_tasks_returns_empty(self) -> None:
        q = TaskQueue()
        assert q.reclaim_tasks("w1") == []


class TestDeadLetter:
    def test_dead_letter_task(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.dead_letter("t1")
        assert q.dead_letter_count() == 1
        assert q.pending_count() == 0


class TestStats:
    def test_get_stats_all_states(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.enqueue("t2")
        q.enqueue("t3")
        q.enqueue("t4")
        q.assign("t1", "w1")
        q.complete("t2", "completed")
        q.complete("t3", "failed")
        q.dead_letter("t4")
        stats = q.get_stats()
        assert stats["assigned"] == 1
        assert stats["completed"] == 1
        assert stats["failed"] == 1
        assert stats["dead_lettered"] == 1
        assert stats["pending"] == 0

    def test_get_stats_empty(self) -> None:
        q = TaskQueue()
        stats = q.get_stats()
        assert stats["total"] == 0


class TestAllDone:
    def test_all_done_when_empty(self) -> None:
        q = TaskQueue()
        assert q.all_done() is True

    def test_all_done_with_pending(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        assert q.all_done() is False

    def test_all_done_with_assigned(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.assign("t1", "w1")
        assert q.all_done() is False

    def test_all_done_after_completion(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.assign("t1", "w1")
        q.complete("t1", "completed")
        assert q.all_done() is True


class TestGetTask:
    def test_get_existing_task(self) -> None:
        q = TaskQueue()
        q.enqueue("t1", {"duration_ms": 200})
        task = q.get_task("t1")
        assert task is not None
        assert task["task_id"] == "t1"
        assert task["status"] == "pending"

    def test_get_nonexistent_task(self) -> None:
        q = TaskQueue()
        assert q.get_task("nope") is None


class TestGetAllTasks:
    def test_get_all_returns_all(self) -> None:
        q = TaskQueue()
        q.enqueue("t1")
        q.enqueue("t2")
        q.enqueue("t3")
        all_tasks = q.get_all_tasks()
        assert len(all_tasks) == 3
        ids = [t["task_id"] for t in all_tasks]
        assert "t1" in ids
        assert "t2" in ids
        assert "t3" in ids
