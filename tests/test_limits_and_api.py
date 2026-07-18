"""Tests for size limits, upper bounds, status validation, and wait_for."""

from __future__ import annotations

import threading
import time

import pytest

from queueue.db import (
    MAX_KEY_LENGTH,
    MAX_LIST_LIMIT,
    MAX_PAYLOAD_BYTES,
    MAX_RESULT_BYTES,
    MAX_RETRIES,
    MAX_TIMEOUT_SECONDS,
    MIN_STALE_AFTER,
)
from queueue.models import JobStatus
from queueue.queue import JobQueue


# ------------------------------------------------------------------ size limits (#11)


def test_enqueue_rejects_oversized_payload(queue: JobQueue):
    # JSON adds quotes around the string, so raw string length near the cap
    # is enough to exceed MAX_PAYLOAD_BYTES once serialized.
    big = "x" * MAX_PAYLOAD_BYTES
    with pytest.raises(ValueError, match="payload exceeds max size"):
        queue.enqueue("echo", {"data": big})


def test_enqueue_accepts_payload_within_limit(queue: JobQueue):
    # Small payload is fine.
    job = queue.enqueue("echo", {"data": "ok"})
    assert job.id >= 1
    assert job.payload == {"data": "ok"}


def test_enqueue_rejects_oversized_key(queue: JobQueue):
    key = "k" * (MAX_KEY_LENGTH + 1)
    with pytest.raises(ValueError, match="key length"):
        queue.enqueue("echo", {}, key=key)


def test_enqueue_accepts_key_at_max_length(queue: JobQueue):
    key = "k" * MAX_KEY_LENGTH
    job = queue.enqueue("echo", {}, key=key)
    assert job.key == key


def test_complete_rejects_oversized_result(queue: JobQueue):
    job = queue.enqueue("echo", {})
    claimed = queue.claim("w")
    assert claimed is not None
    big = "r" * (MAX_RESULT_BYTES + 1)
    with pytest.raises(ValueError, match="result exceeds max size"):
        queue.complete(
            job.id, "w", result=big, claim_token=claimed.claim_token
        )
    still = queue.get(job.id)
    assert still is not None
    assert still.status == JobStatus.RUNNING


def test_complete_accepts_result_within_limit(queue: JobQueue):
    job = queue.enqueue("echo", {})
    claimed = queue.claim("w")
    assert claimed is not None
    result = "r" * 100
    done = queue.complete(
        job.id, "w", result=result, claim_token=claimed.claim_token
    )
    assert done is not None
    assert done.status == JobStatus.SUCCEEDED
    assert done.result == result


def test_list_jobs_rejects_limit_above_max(queue: JobQueue):
    with pytest.raises(ValueError, match="limit must be <="):
        queue.list_jobs(limit=MAX_LIST_LIMIT + 1)


def test_list_jobs_accepts_limit_at_max(queue: JobQueue):
    jobs = queue.list_jobs(limit=MAX_LIST_LIMIT)
    assert jobs == []


# ------------------------------------------------------------------ upper bounds (#13)


def test_enqueue_rejects_max_retries_above_cap(queue: JobQueue):
    with pytest.raises(ValueError, match="max_retries"):
        queue.enqueue("echo", {}, max_retries=MAX_RETRIES + 1)


def test_enqueue_accepts_max_retries_at_cap(queue: JobQueue):
    job = queue.enqueue("echo", {}, max_retries=MAX_RETRIES)
    assert job.max_retries == MAX_RETRIES


def test_enqueue_rejects_timeout_above_cap(queue: JobQueue):
    with pytest.raises(ValueError, match="timeout_seconds"):
        queue.enqueue("echo", {}, timeout_seconds=MAX_TIMEOUT_SECONDS + 1)


def test_enqueue_accepts_timeout_at_cap(queue: JobQueue):
    job = queue.enqueue("echo", {}, timeout_seconds=MAX_TIMEOUT_SECONDS)
    assert job.timeout_seconds == MAX_TIMEOUT_SECONDS


def test_requeue_stale_rejects_below_min(queue: JobQueue):
    with pytest.raises(ValueError, match="stale_after_seconds"):
        queue.requeue_stale(stale_after_seconds=0)
    with pytest.raises(ValueError, match="stale_after_seconds"):
        queue.requeue_stale(stale_after_seconds=MIN_STALE_AFTER - 0.01)


def test_requeue_stale_accepts_min(queue: JobQueue):
    ids = queue.requeue_stale(stale_after_seconds=MIN_STALE_AFTER)
    assert ids == []


# ------------------------------------------------------------------ status validation (#18)


def test_list_jobs_invalid_status_raises(queue: JobQueue):
    with pytest.raises(ValueError, match="invalid status"):
        queue.list_jobs(status="not-a-status")


def test_count_invalid_status_raises(queue: JobQueue):
    with pytest.raises(ValueError, match="invalid status"):
        queue.count(status="bogus")


def test_list_jobs_and_count_accept_status_string(queue: JobQueue):
    queue.enqueue("echo", {})
    jobs = queue.list_jobs(status="pending")
    assert len(jobs) == 1
    assert queue.count(status="pending") == 1
    assert queue.count(status=JobStatus.PENDING) == 1


# ------------------------------------------------------------------ wait_for (#27)


def test_wait_for_returns_when_terminal(queue: JobQueue):
    job = queue.enqueue("echo", {})
    claimed = queue.claim("w")
    assert claimed is not None

    def complete_soon():
        time.sleep(0.05)
        queue.complete(
            job.id, "w", result="done", claim_token=claimed.claim_token
        )

    t = threading.Thread(target=complete_soon)
    t.start()
    done = queue.wait_for(job.id, timeout=2.0, poll_interval=0.02)
    t.join()
    assert done.status == JobStatus.SUCCEEDED
    assert done.result == "done"


def test_wait_for_timeout(queue: JobQueue):
    job = queue.enqueue("echo", {})
    with pytest.raises(TimeoutError, match="timed out"):
        queue.wait_for(job.id, timeout=0.15, poll_interval=0.05)
    still = queue.get(job.id)
    assert still is not None
    assert still.status == JobStatus.PENDING


def test_wait_for_already_terminal(queue: JobQueue):
    job = queue.enqueue("echo", {})
    claimed = queue.claim("w")
    assert claimed is not None
    queue.complete(job.id, "w", result="ok", claim_token=claimed.claim_token)
    done = queue.wait_for(job.id, timeout=1.0)
    assert done.status == JobStatus.SUCCEEDED


def test_wait_for_missing_job(queue: JobQueue):
    with pytest.raises(ValueError, match="not found"):
        queue.wait_for(99999, timeout=0.5)


def test_wait_for_invalid_poll_interval(queue: JobQueue):
    job = queue.enqueue("echo", {})
    with pytest.raises(ValueError, match="poll_interval"):
        queue.wait_for(job.id, poll_interval=0)


# ------------------------------------------------------------------ claim RETURNING / index smoke


def test_claim_returns_full_job(queue: JobQueue):
    enqueued = queue.enqueue("echo", {"n": 1}, priority=5)
    claimed = queue.claim("worker-x")
    assert claimed is not None
    assert claimed.id == enqueued.id
    assert claimed.status == JobStatus.RUNNING
    assert claimed.worker_id == "worker-x"
    assert claimed.claim_token
    assert claimed.payload == {"n": 1}
    assert claimed.priority == 5
    assert claimed.attempts == 1
