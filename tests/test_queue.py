"""Tests for enqueue, claim, complete, fail, cancel, and stale recovery."""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timedelta, timezone

import pytest

from queueue.models import JobStatus
from queueue.queue import JobQueue


def test_enqueue_and_get(queue: JobQueue):
    job = queue.enqueue("echo", {"message": "hi"}, max_retries=2, timeout_seconds=10)
    assert job.id >= 1
    assert job.status == JobStatus.PENDING
    assert job.payload == {"message": "hi"}
    assert job.max_retries == 2
    assert job.timeout_seconds == 10
    assert job.attempts == 0

    fetched = queue.get(job.id)
    assert fetched is not None
    assert fetched.id == job.id
    assert fetched.job_type == "echo"


def test_enqueue_validation(queue: JobQueue):
    with pytest.raises(ValueError):
        queue.enqueue("", {})
    with pytest.raises(ValueError):
        queue.enqueue("echo", max_retries=-1)
    with pytest.raises(ValueError):
        queue.enqueue("echo", timeout_seconds=0)


def test_claim_increments_attempts_and_sets_running(queue: JobQueue):
    job = queue.enqueue("echo", {"m": 1})
    claimed = queue.claim("worker-a")
    assert claimed is not None
    assert claimed.id == job.id
    assert claimed.status == JobStatus.RUNNING
    assert claimed.worker_id == "worker-a"
    assert claimed.attempts == 1
    assert claimed.claimed_at is not None


def test_claim_is_exclusive(queue: JobQueue):
    queue.enqueue("echo", {"n": 1})
    a = queue.claim("w1")
    b = queue.claim("w2")
    assert a is not None
    assert b is None  # only one pending job


def test_claim_respects_delay(queue: JobQueue):
    queue.enqueue("echo", {}, delay_seconds=3600)
    assert queue.claim("w") is None


def test_complete_only_by_owner(queue: JobQueue):
    job = queue.enqueue("echo", {})
    claimed = queue.claim("owner")
    assert claimed is not None
    assert claimed.claim_token

    # Wrong worker cannot complete
    assert queue.complete(
        job.id, "other", result="nope", claim_token=claimed.claim_token
    ) is None
    # Wrong token cannot complete
    assert queue.complete(
        job.id, "owner", result="nope", claim_token="wrong-token"
    ) is None
    still = queue.get(job.id)
    assert still is not None
    assert still.status == JobStatus.RUNNING

    done = queue.complete(
        job.id, "owner", result={"ok": True}, claim_token=claimed.claim_token
    )
    assert done is not None
    assert done.status == JobStatus.SUCCEEDED
    assert done.result is not None
    assert json.loads(done.result) == {"ok": True}
    assert done.worker_id is None


def test_fail_requeues_until_max_retries(queue: JobQueue):
    job = queue.enqueue("fail", {}, max_retries=2)  # 3 total attempts

    for attempt in range(1, 3):
        claimed = queue.claim("w")
        assert claimed is not None
        assert claimed.attempts == attempt
        failed = queue.fail(
            job.id, "w", error=f"boom-{attempt}", claim_token=claimed.claim_token
        )
        assert failed is not None
        assert failed.status == JobStatus.PENDING
        assert failed.error == f"boom-{attempt}"

    # Third attempt exhausts retries
    claimed = queue.claim("w")
    assert claimed is not None
    assert claimed.attempts == 3
    terminal = queue.fail(
        job.id, "w", error="final", claim_token=claimed.claim_token
    )
    assert terminal is not None
    assert terminal.status == JobStatus.FAILED
    assert terminal.error == "final"
    assert queue.claim("w") is None


def test_fail_with_requeue_false_marks_failed(queue: JobQueue):
    job = queue.enqueue("echo", {}, max_retries=5)
    claimed = queue.claim("w")
    assert claimed is not None
    out = queue.fail(
        job.id, "w", error="hard fail", requeue=False, claim_token=claimed.claim_token
    )
    assert out is not None
    assert out.status == JobStatus.FAILED


def test_cancel_pending_only(queue: JobQueue):
    pending = queue.enqueue("echo", {})
    cancelled = queue.cancel(pending.id)
    assert cancelled is not None
    assert cancelled.status == JobStatus.CANCELLED

    running = queue.enqueue("echo", {})
    queue.claim("w")
    assert queue.cancel(running.id) is None
    assert queue.get(running.id).status == JobStatus.RUNNING

    # Already cancelled
    assert queue.cancel(pending.id) is None


def test_release_returns_to_pending(queue: JobQueue):
    job = queue.enqueue("echo", {})
    claimed = queue.claim("w")
    assert claimed is not None
    assert claimed.attempts == 1
    assert claimed.claim_token

    released = queue.release(job.id, "w", claim_token=claimed.claim_token)
    assert released is not None
    assert released.status == JobStatus.PENDING
    assert released.worker_id is None
    # attempt restored so shutdown does not burn retries
    assert released.attempts == 0

    # Wrong owner cannot release
    claimed2 = queue.claim("w2")
    assert claimed2 is not None
    assert queue.release(job.id, "w", claim_token=claimed2.claim_token) is None
    assert queue.release(
        job.id, "w2", claim_token="bad"
    ) is None


def test_list_and_stats(queue: JobQueue):
    queue.enqueue("echo", {})
    queue.enqueue("echo", {})
    queue.enqueue("echo", {})
    claimed = queue.claim("w")
    assert claimed is not None
    queue.complete(claimed.id, "w", "ok", claim_token=claimed.claim_token)

    all_jobs = queue.list_jobs(limit=10)
    assert len(all_jobs) == 3
    pending = queue.list_jobs(status=JobStatus.PENDING)
    assert len(pending) == 2
    succeeded = queue.list_jobs(status="succeeded")
    assert len(succeeded) == 1

    stats = queue.stats()
    assert stats["pending"] == 2
    assert stats["succeeded"] == 1
    assert stats["total"] == 3


def test_requeue_stale(queue: JobQueue, db_path):
    job = queue.enqueue("echo", {})
    queue.claim("dead-worker")

    # Backdate claimed_at so it looks stale
    old = (datetime.now(timezone.utc) - timedelta(seconds=600)).strftime(
        "%Y-%m-%dT%H:%M:%S.%fZ"
    )
    queue._conn.execute(
        "UPDATE jobs SET claimed_at = ?, heartbeat_at = ? WHERE id = ?",
        (old, old, job.id),
    )

    ids = queue.requeue_stale(stale_after_seconds=60)
    assert ids == [job.id]
    refreshed = queue.get(job.id)
    assert refreshed is not None
    assert refreshed.status == JobStatus.PENDING
    assert refreshed.worker_id is None


def test_concurrent_claim_only_one_wins(db_path):
    """Multiple threads racing claim — exactly one gets the job."""
    q = JobQueue(db_path)
    q.enqueue("echo", {"race": True})
    q.close()

    winners: list[str] = []
    lock = threading.Lock()

    def worker(wid: str):
        local = JobQueue(db_path)
        try:
            job = local.claim(wid)
            if job is not None:
                with lock:
                    winners.append(wid)
        finally:
            local.close()

    threads = [threading.Thread(target=worker, args=(f"t{i}",)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(winners) == 1

    verify = JobQueue(db_path)
    try:
        assert verify.count(JobStatus.RUNNING) == 1
        assert verify.count(JobStatus.PENDING) == 0
    finally:
        verify.close()


def test_fifo_claim_order(queue: JobQueue):
    ids = [queue.enqueue("echo", {"i": i}).id for i in range(3)]
    for expected in ids:
        claimed = queue.claim("w")
        assert claimed is not None
        assert claimed.id == expected
        queue.complete(claimed.id, "w", "ok", claim_token=claimed.claim_token)
